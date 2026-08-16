mod accounting;

use std::collections::BTreeMap;
use std::ffi::c_void;
use std::sync::LazyLock;

use accounting::{Counters, Registry, Usage};
use valkey_module::alloc::ValkeyAlloc;
use valkey_module::configuration::{
    register_string_configuration, ConfigurationContext, ConfigurationFlags,
};
use valkey_module::raw::{self, ModuleOptions};
use valkey_module::{
    valkey_module, Context, InfoContext, Status, ValkeyError, ValkeyGILGuard, ValkeyResult,
    ValkeyString, ValkeyValue,
};

const KEY_MEMORY_DELTA_EVENT_ID: u64 = 24;
const EVENT_DATA_VERSION: u64 = 1;

#[repr(C)]
struct KeyMemoryDelta {
    version: u64,
    key: *mut raw::RedisModuleString,
    old_bytes: u64,
    new_bytes: u64,
    dbnum: i32,
    old_exists: i32,
    new_exists: i32,
}

#[repr(C)]
struct FlushInfo {
    version: u64,
    sync: i32,
    dbnum: i32,
}

#[repr(C)]
struct SwapDbInfo {
    version: u64,
    dbnum_first: i32,
    dbnum_second: i32,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum AccountingState {
    Ready,
    Loading,
    Degraded,
}

impl AccountingState {
    fn name(self) -> &'static str {
        match self {
            Self::Ready => "ready",
            Self::Loading => "loading",
            Self::Degraded => "degraded",
        }
    }
}

struct Accounting {
    registry: Registry,
    unmatched_live: Usage,
    unmatched_staging: Usage,
    generation: u64,
    events: u64,
    errors: u64,
    discarded_drift_bytes: u64,
    loading: bool,
    degraded: bool,
    async_staging: bool,
    pre_async_degraded: bool,
    async_errors_at_start: u64,
}

impl Default for Accounting {
    fn default() -> Self {
        Self {
            registry: Registry::parse("", None).expect("empty registry is valid"),
            unmatched_live: Usage::default(),
            unmatched_staging: Usage::default(),
            generation: 0,
            events: 0,
            errors: 0,
            discarded_drift_bytes: 0,
            loading: false,
            degraded: false,
            async_staging: false,
            pre_async_degraded: false,
            async_errors_at_start: 0,
        }
    }
}

impl Accounting {
    fn state(&self) -> AccountingState {
        if self.loading {
            AccountingState::Loading
        } else if self.degraded {
            AccountingState::Degraded
        } else {
            AccountingState::Ready
        }
    }

    fn configure(&mut self, config: &str) -> Result<(), &'static str> {
        if self.loading || self.async_staging {
            return Err("tenant prefixes cannot be changed while data is loading");
        }
        let candidate = Registry::parse(config, Some(&self.registry))?;
        let adds_prefix = candidate
            .tenants
            .iter()
            .any(|tenant| self.registry.exact_index(&tenant.prefix).is_none());
        if adds_prefix
            && (self.unmatched_live.total.keys != 0 || self.unmatched_staging.total.keys != 0)
        {
            return Err(
                "a tenant prefix can be added only when the unmatched tracked key count is zero",
            );
        }
        let discarded = self
            .registry
            .tenants
            .iter()
            .filter(|old| candidate.exact_index(&old.prefix).is_none())
            .fold(0_u64, |sum, old| {
                sum.saturating_add(old.live.total.bytes)
                    .saturating_add(old.staging.total.bytes)
            });
        self.registry = candidate;
        self.generation = self.generation.saturating_add(1);
        if discarded != 0 {
            self.discarded_drift_bytes = self.discarded_drift_bytes.saturating_add(discarded);
            self.record_error();
        }
        Ok(())
    }

    fn record_error(&mut self) {
        self.errors = self.errors.saturating_add(1);
        self.degraded = true;
    }

    fn apply_delta(&mut self, key: &[u8], delta: &KeyMemoryDelta) {
        let tenant_index = self.registry.matching_index(key);
        let valid = if let Some(index) = tenant_index {
            let usage = if self.async_staging {
                &mut self.registry.tenants[index].staging
            } else {
                &mut self.registry.tenants[index].live
            };
            usage.apply(
                delta.dbnum,
                delta.old_bytes,
                delta.new_bytes,
                delta.old_exists != 0,
                delta.new_exists != 0,
            )
        } else {
            let usage = if self.async_staging {
                &mut self.unmatched_staging
            } else {
                &mut self.unmatched_live
            };
            usage.apply(
                delta.dbnum,
                delta.old_bytes,
                delta.new_bytes,
                delta.old_exists != 0,
                delta.new_exists != 0,
            )
        };
        self.events = self.events.saturating_add(1);
        if !valid {
            self.record_error();
        }
    }

    fn clear_live_db(&mut self, db: Option<i32>) {
        let mut valid = self.unmatched_live.clear_db(db);
        for tenant in &mut self.registry.tenants {
            valid &= tenant.live.clear_db(db);
        }
        if !valid {
            self.record_error();
        }
    }

    fn clear_usages(&mut self, staging: bool) {
        if staging {
            self.unmatched_staging = Usage::default();
            for tenant in &mut self.registry.tenants {
                tenant.staging = Usage::default();
            }
        } else {
            self.unmatched_live = Usage::default();
            for tenant in &mut self.registry.tenants {
                tenant.live = Usage::default();
            }
        }
    }

    fn swap_live_databases(&mut self, first: i32, second: i32) {
        self.unmatched_live.swap_db(first, second);
        for tenant in &mut self.registry.tenants {
            tenant.live.swap_db(first, second);
        }
    }

    fn begin_loading(&mut self) {
        self.loading = true;
        if !self.async_staging {
            self.clear_usages(false);
            self.degraded = false;
        }
    }

    fn finish_loading(&mut self, succeeded: bool) {
        if self.async_staging {
            return;
        }
        self.loading = false;
        if !succeeded {
            self.record_error();
        }
    }

    fn begin_async_load(&mut self) {
        self.clear_usages(true);
        self.pre_async_degraded = self.degraded;
        self.async_errors_at_start = self.errors;
        self.async_staging = true;
        self.loading = true;
    }

    fn abort_async_load(&mut self) {
        self.clear_usages(true);
        self.async_staging = false;
        self.loading = false;
        self.degraded = self.pre_async_degraded;
    }

    fn complete_async_load(&mut self) {
        self.unmatched_live = std::mem::take(&mut self.unmatched_staging);
        for tenant in &mut self.registry.tenants {
            tenant.live = std::mem::take(&mut tenant.staging);
        }
        self.async_staging = false;
        self.loading = false;
        self.degraded = self.errors != self.async_errors_at_start;
    }

    fn total(&self) -> Counters {
        self.registry
            .tenants
            .iter()
            .fold(self.unmatched_live.total, |mut total, tenant| {
                total.bytes = total.bytes.saturating_add(tenant.live.total.bytes);
                total.keys = total.keys.saturating_add(tenant.live.total.keys);
                total
            })
    }
}

static ACCOUNTING: LazyLock<ValkeyGILGuard<Accounting>> =
    LazyLock::new(|| ValkeyGILGuard::new(Accounting::default()));
static PREFIXES: LazyLock<ValkeyGILGuard<String>> =
    LazyLock::new(|| ValkeyGILGuard::new(String::new()));

fn prefixes_changed(
    context: &ConfigurationContext,
    _name: &str,
    value: &'static ValkeyGILGuard<String>,
) -> Result<(), ValkeyError> {
    let config = value.lock(context).clone();
    let mut accounting = ACCOUNTING.lock(context);
    accounting
        .configure(&config)
        .map_err(|message| ValkeyError::Str(message))
}

extern "C" fn key_memory_delta_callback(
    ctx: *mut raw::RedisModuleCtx,
    _event: raw::RedisModuleEvent,
    _subevent: u64,
    data: *mut c_void,
) {
    if data.is_null() {
        return;
    }
    let context = Context::new(ctx);
    let delta = unsafe { &*(data.cast::<KeyMemoryDelta>()) };
    if delta.version != EVENT_DATA_VERSION || delta.key.is_null() {
        let mut accounting = ACCOUNTING.lock(&context);
        accounting.record_error();
        return;
    }
    let key = ValkeyString::string_as_slice(delta.key);
    ACCOUNTING.lock(&context).apply_delta(key, delta);
}

extern "C" fn flush_callback(
    ctx: *mut raw::RedisModuleCtx,
    _event: raw::RedisModuleEvent,
    subevent: u64,
    data: *mut c_void,
) {
    if subevent != raw::REDISMODULE_SUBEVENT_FLUSHDB_END || data.is_null() {
        return;
    }
    let context = Context::new(ctx);
    let info = unsafe { &*(data.cast::<FlushInfo>()) };
    if info.version != EVENT_DATA_VERSION {
        ACCOUNTING.lock(&context).record_error();
        return;
    }
    let db = (info.dbnum >= 0).then_some(info.dbnum);
    ACCOUNTING.lock(&context).clear_live_db(db);
}

extern "C" fn swap_db_callback(
    ctx: *mut raw::RedisModuleCtx,
    _event: raw::RedisModuleEvent,
    _subevent: u64,
    data: *mut c_void,
) {
    if data.is_null() {
        return;
    }
    let context = Context::new(ctx);
    let info = unsafe { &*(data.cast::<SwapDbInfo>()) };
    if info.version != EVENT_DATA_VERSION {
        ACCOUNTING.lock(&context).record_error();
        return;
    }
    ACCOUNTING
        .lock(&context)
        .swap_live_databases(info.dbnum_first, info.dbnum_second);
}

extern "C" fn loading_callback(
    ctx: *mut raw::RedisModuleCtx,
    _event: raw::RedisModuleEvent,
    subevent: u64,
    _data: *mut c_void,
) {
    let context = Context::new(ctx);
    let mut accounting = ACCOUNTING.lock(&context);
    match subevent {
        raw::REDISMODULE_SUBEVENT_LOADING_RDB_START
        | raw::REDISMODULE_SUBEVENT_LOADING_AOF_START
        | raw::REDISMODULE_SUBEVENT_LOADING_REPL_START => accounting.begin_loading(),
        raw::REDISMODULE_SUBEVENT_LOADING_ENDED => accounting.finish_loading(true),
        raw::REDISMODULE_SUBEVENT_LOADING_FAILED => accounting.finish_loading(false),
        _ => accounting.record_error(),
    }
}

extern "C" fn async_load_callback(
    ctx: *mut raw::RedisModuleCtx,
    _event: raw::RedisModuleEvent,
    subevent: u64,
    _data: *mut c_void,
) {
    let context = Context::new(ctx);
    let mut accounting = ACCOUNTING.lock(&context);
    match subevent {
        raw::REDISMODULE_SUBEVENT_REPL_ASYNC_LOAD_STARTED => accounting.begin_async_load(),
        raw::REDISMODULE_SUBEVENT_REPL_ASYNC_LOAD_ABORTED => accounting.abort_async_load(),
        raw::REDISMODULE_SUBEVENT_REPL_ASYNC_LOAD_COMPLETED => accounting.complete_async_load(),
        _ => accounting.record_error(),
    }
}

fn subscribe(
    context: &Context,
    event_id: u64,
    callback: raw::RedisModuleEventCallback,
) -> Result<(), ValkeyError> {
    let status = unsafe {
        raw::RedisModule_SubscribeToServerEvent.unwrap()(
            context.ctx,
            raw::RedisModuleEvent {
                id: event_id,
                dataver: EVENT_DATA_VERSION,
            },
            callback,
        )
    };
    if status == raw::REDISMODULE_OK as i32 {
        Ok(())
    } else {
        Err(ValkeyError::Str(
            "failed subscribing to a required server event",
        ))
    }
}

fn all_databases_empty(context: &Context) -> bool {
    let original = unsafe { raw::RedisModule_GetSelectedDb.unwrap()(context.ctx) };
    let mut empty = true;
    let mut db = 0;
    loop {
        let selected = unsafe { raw::RedisModule_SelectDb.unwrap()(context.ctx, db) };
        if selected != raw::REDISMODULE_OK as i32 {
            break;
        }
        if unsafe { raw::RedisModule_DbSize.unwrap()(context.ctx) } != 0 {
            empty = false;
            break;
        }
        db += 1;
    }
    unsafe {
        raw::RedisModule_SelectDb.unwrap()(context.ctx, original);
    }
    empty
}

fn init(context: &Context, _args: &[ValkeyString]) -> Status {
    register_string_configuration(
        context,
        "prefixes",
        &*PREFIXES,
        "",
        ConfigurationFlags::DEFAULT | ConfigurationFlags::DENY_LOADING,
        None,
        Some(Box::new(prefixes_changed)),
    );
    let configs_loaded = unsafe { raw::RedisModule_LoadConfigs.unwrap()(context.ctx) };
    if configs_loaded != raw::REDISMODULE_OK as i32 {
        context.log_warning("tenantmem could not load its prefix configuration");
        return Status::Err;
    }
    if !all_databases_empty(context) {
        context.log_warning("tenantmem must be loaded before data; refusing a nonempty instance");
        return Status::Err;
    }
    let subscriptions = [
        subscribe(
            context,
            KEY_MEMORY_DELTA_EVENT_ID,
            Some(key_memory_delta_callback),
        ),
        subscribe(
            context,
            raw::REDISMODULE_EVENT_FLUSHDB,
            Some(flush_callback),
        ),
        subscribe(
            context,
            raw::REDISMODULE_EVENT_SWAPDB,
            Some(swap_db_callback),
        ),
        subscribe(
            context,
            raw::REDISMODULE_EVENT_LOADING,
            Some(loading_callback),
        ),
        subscribe(
            context,
            raw::REDISMODULE_EVENT_REPL_ASYNC_LOAD,
            Some(async_load_callback),
        ),
    ];
    if subscriptions.iter().any(Result::is_err) {
        context.log_warning("tenantmem could not subscribe to all required server events");
        return Status::Err;
    }
    context.set_module_options(ModuleOptions::HANDLE_REPL_ASYNC_LOAD);
    Status::Ok
}

fn deinit(context: &Context) -> Status {
    *ACCOUNTING.lock(context) = Accounting::default();
    Status::Ok
}

fn parse_scope(context: &Context, argument: &ValkeyString) -> Result<Option<i32>, ValkeyError> {
    if argument.as_slice().eq_ignore_ascii_case(b"ALL") {
        return Ok(None);
    }
    let requested = argument.parse_integer()?;
    let db = i32::try_from(requested)
        .ok()
        .filter(|db| *db >= 0)
        .ok_or(ValkeyError::Str("ERR invalid database scope"))?;
    let original = unsafe { raw::RedisModule_GetSelectedDb.unwrap()(context.ctx) };
    let selected = unsafe { raw::RedisModule_SelectDb.unwrap()(context.ctx, db) };
    unsafe {
        raw::RedisModule_SelectDb.unwrap()(context.ctx, original);
    }
    if selected != raw::REDISMODULE_OK as i32 {
        return Err(ValkeyError::Str("ERR invalid database scope"));
    }
    Ok(Some(db))
}

fn parse_optional_db(
    context: &Context,
    args: &[ValkeyString],
    offset: usize,
) -> Result<Option<i32>, ValkeyError> {
    if args.len() == offset {
        return Ok(None);
    }
    if args.len() != offset + 2 || !args[offset].as_slice().eq_ignore_ascii_case(b"DB") {
        return Err(ValkeyError::Str("ERR expected DB dbid|ALL"));
    }
    parse_scope(context, &args[offset + 1])
}

fn integer(value: u64) -> ValkeyValue {
    ValkeyValue::Integer(i64::try_from(value).unwrap_or(i64::MAX))
}

fn usage_reply(counters: Counters, state: AccountingState) -> ValkeyValue {
    BTreeMap::from([
        ("bytes", integer(counters.bytes)),
        ("keys", integer(counters.keys)),
        ("state", ValkeyValue::SimpleStringStatic(state.name())),
    ])
    .into()
}

fn usage_command(context: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() != 2 && args.len() != 4 {
        return Err(ValkeyError::WrongArity);
    }
    let db = parse_optional_db(context, &args, 2)?;
    let accounting = ACCOUNTING.lock(context);
    let index = accounting
        .registry
        .exact_index(args[1].as_slice())
        .ok_or(ValkeyError::Str("ERR unknown tenant prefix"))?;
    Ok(usage_reply(
        accounting.registry.tenants[index].live.get(db),
        accounting.state(),
    ))
}

fn unmatched_command(context: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() != 1 && args.len() != 3 {
        return Err(ValkeyError::WrongArity);
    }
    let db = parse_optional_db(context, &args, 1)?;
    let accounting = ACCOUNTING.lock(context);
    Ok(usage_reply(
        accounting.unmatched_live.get(db),
        accounting.state(),
    ))
}

fn list_command(context: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() < 2 {
        return Err(ValkeyError::WrongArity);
    }
    let cursor = usize::try_from(args[1].parse_unsigned_integer()?)
        .map_err(|_| ValkeyError::Str("ERR invalid cursor"))?;
    let mut count = 10_usize;
    let mut db = None;
    let mut option = 2;
    while option < args.len() {
        if option + 1 >= args.len() {
            return Err(ValkeyError::Str("ERR missing option value"));
        }
        if args[option].as_slice().eq_ignore_ascii_case(b"COUNT") {
            count = usize::try_from(args[option + 1].parse_unsigned_integer()?)
                .map_err(|_| ValkeyError::Str("ERR COUNT must be between 1 and 1000"))?;
            if !(1..=1000).contains(&count) {
                return Err(ValkeyError::Str("ERR COUNT must be between 1 and 1000"));
            }
        } else if args[option].as_slice().eq_ignore_ascii_case(b"DB") {
            db = parse_scope(context, &args[option + 1])?;
        } else {
            return Err(ValkeyError::Str("ERR unknown option"));
        }
        option += 2;
    }

    let accounting = ACCOUNTING.lock(context);
    if cursor > accounting.registry.tenants.len() {
        return Err(ValkeyError::Str("ERR invalid cursor"));
    }
    let end = cursor
        .saturating_add(count)
        .min(accounting.registry.tenants.len());
    let next = if end == accounting.registry.tenants.len() {
        0
    } else {
        end
    };
    let rows = accounting.registry.tenants[cursor..end]
        .iter()
        .map(|tenant| {
            let counters = tenant.live.get(db);
            ValkeyValue::Array(vec![
                ValkeyValue::StringBuffer(tenant.prefix.clone()),
                integer(counters.bytes),
                integer(counters.keys),
            ])
        })
        .collect();
    Ok(ValkeyValue::Array(vec![
        ValkeyValue::Integer(next as i64),
        ValkeyValue::Array(rows),
    ]))
}

fn status_command(context: &Context, args: Vec<ValkeyString>) -> ValkeyResult {
    if args.len() != 1 {
        return Err(ValkeyError::WrongArity);
    }
    let accounting = ACCOUNTING.lock(context);
    let total = accounting.total();
    Ok(BTreeMap::from([
        (
            "state",
            ValkeyValue::SimpleStringStatic(accounting.state().name()),
        ),
        ("generation", integer(accounting.generation)),
        (
            "registry_hash",
            ValkeyValue::BulkString(format!("{:016x}", accounting.registry.hash)),
        ),
        ("tenants", integer(accounting.registry.tenants.len() as u64)),
        ("bytes", integer(total.bytes)),
        ("keys", integer(total.keys)),
        (
            "unmatched_bytes",
            integer(accounting.unmatched_live.total.bytes),
        ),
        (
            "unmatched_keys",
            integer(accounting.unmatched_live.total.keys),
        ),
        ("events", integer(accounting.events)),
        ("errors", integer(accounting.errors)),
        (
            "discarded_drift_bytes",
            integer(accounting.discarded_drift_bytes),
        ),
    ])
    .into())
}

fn info(context: &InfoContext, _for_crash_report: bool) {
    // INFO callbacks run under the server lock. The SDK's InfoContext does not
    // yet implement its lock-indicator trait, so use its documented dummy
    // command context solely as the type-level lock proof.
    let gil = Context::dummy();
    let accounting = ACCOUNTING.lock(&gil);
    let total = accounting.total();
    let _ = context
        .builder()
        .add_section("tenant_memory")
        .field("state", accounting.state().name())
        .and_then(|builder| builder.field("tenants", accounting.registry.tenants.len() as u64))
        .and_then(|builder| builder.field("bytes", total.bytes))
        .and_then(|builder| builder.field("keys", total.keys))
        .and_then(|builder| builder.field("unmatched_bytes", accounting.unmatched_live.total.bytes))
        .and_then(|builder| builder.field("unmatched_keys", accounting.unmatched_live.total.keys))
        .and_then(|builder| builder.field("events", accounting.events))
        .and_then(|builder| builder.field("errors", accounting.errors))
        .and_then(|builder| builder.build_section())
        .and_then(|builder| builder.build_info());
}

valkey_module! {
    name: "tenantmem",
    version: 1,
    allocator: (ValkeyAlloc, ValkeyAlloc),
    data_types: [],
    init: init,
    deinit: deinit,
    info: info,
    acl_categories: [
        "tenant-memory"
    ]
    commands: [
        ["tenantmem.usage", usage_command, "readonly fast", 0, 0, 0, "tenant-memory"],
        ["tenantmem.unmatched", unmatched_command, "readonly fast", 0, 0, 0, "tenant-memory"],
        ["tenantmem.list", list_command, "readonly", 0, 0, 0, "tenant-memory"],
        ["tenantmem.status", status_command, "readonly fast", 0, 0, 0, "tenant-memory"],
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adding_a_prefix_cannot_reclassify_existing_unmatched_keys() {
        let mut accounting = Accounting::default();
        accounting.configure("dGVuYW50LWE6").unwrap();
        assert!(accounting.unmatched_live.apply(0, 0, 128, false, true));

        assert_eq!(
            accounting.configure("dGVuYW50LWE6,bmV3Og"),
            Err("a tenant prefix can be added only when the unmatched tracked key count is zero")
        );
        assert_eq!(accounting.registry.tenants.len(), 1);
        assert_eq!(accounting.unmatched_live.total.keys, 1);
    }
}
