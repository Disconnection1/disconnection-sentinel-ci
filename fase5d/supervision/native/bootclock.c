/*
 * Sentinel 5A.1: one tiny, read-only native clock function.
 * Linux and Android share CLOCK_BOOTTIME, which includes suspend time.
 * Stable Node-API v1 ABI. Resolve public functions at load time so the
 * Android linker need not link a particular libnode or download headers.
 * No filesystem, network, subprocess, or WhatsApp access.
 */
#define _GNU_SOURCE
#include <time.h>
#include <stdint.h>
#include <stddef.h>
#include <dlfcn.h>
#include <limits.h>

/* Opaque types and signatures of the four public Node-API v1 functions
   used below. These are ABI declarations, not Node internals. */
typedef struct napi_env__ *napi_env;
typedef struct napi_value__ *napi_value;
typedef struct napi_callback_info__ *napi_callback_info;
typedef enum { napi_ok = 0 } napi_status;
typedef napi_value (*napi_callback)(napi_env, napi_callback_info);
typedef napi_status (*make_fn)(napi_env, const char *, size_t, napi_callback, void *, napi_value *);
typedef napi_status (*set_prop)(napi_env, napi_value, const char *, napi_value);
typedef napi_status (*make_i64)(napi_env, int64_t, napi_value *);
typedef napi_status (*throw_err)(napi_env, const char *, const char *);

static make_fn create_fn;
static set_prop set_named;
static make_i64 create_i64;
static throw_err throw_error;

static napi_value now_ms(napi_env env, napi_callback_info info) {
    (void)info;
    struct timespec t;
    napi_value out = NULL;
    if (clock_gettime(CLOCK_BOOTTIME, &t) != 0 ||
        t.tv_sec < 0 || t.tv_nsec < 0 || t.tv_nsec >= 1000000000L ||
        (uint64_t)t.tv_sec > UINT64_C(9007199254740)) {
        (void)throw_error(env, "BOOT_CLOCK_UNAVAILABLE", "BOOT_CLOCK_UNAVAILABLE");
        return NULL;
    }
    int64_t ms = (int64_t)t.tv_sec * INT64_C(1000) + t.tv_nsec / 1000000L;
    if (ms > INT64_C(9007199254740991) || create_i64(env, ms, &out) != napi_ok) {
        (void)throw_error(env, "BOOT_CLOCK_UNAVAILABLE", "BOOT_CLOCK_UNAVAILABLE");
        return NULL;
    }
    return out;
}

/* Public entrypoints normally emitted by NAPI_MODULE_INIT (module ABI 1). */
__attribute__((visibility("default")))
int32_t node_api_module_get_api_version_v1(void) { return 1; }

__attribute__((visibility("default")))
napi_value napi_register_module_v1(napi_env env, napi_value exports) {
    /* POSIX dlsym supports conversion to a function pointer. Do not fall
       back to an unverified clock if any public symbol is missing. */
    create_fn = (make_fn)dlsym(RTLD_DEFAULT, "napi_create_function");
    set_named = (set_prop)dlsym(RTLD_DEFAULT, "napi_set_named_property");
    create_i64 = (make_i64)dlsym(RTLD_DEFAULT, "napi_create_int64");
    throw_error = (throw_err)dlsym(RTLD_DEFAULT, "napi_throw_error");
    if (!create_fn || !set_named || !create_i64 || !throw_error) return NULL;
    napi_value fn = NULL;
    if (create_fn(env, "now", 3, now_ms, NULL, &fn) != napi_ok ||
        set_named(env, exports, "now", fn) != napi_ok) {
        (void)throw_error(env, "BOOT_CLOCK_UNAVAILABLE", "BOOT_CLOCK_UNAVAILABLE");
        return NULL;
    }
    return exports;
}
