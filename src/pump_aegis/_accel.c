/* clang-format off */
#define _GNU_SOURCE
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <structmember.h>
#include <math.h>
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <time.h>
#define PUMP_PID "6EF8rrecthR5Dkzon8Nwu78hRvfCKubJ14M5uBEwF6P"
#define ZERO_PK  "11111111111111111111111111111111"
#define WSOL_PK  "So11111111111111111111111111111111111111112"
#define M_OBJ(T,f) {#f,T_OBJECT_EX,offsetof(T,f),0,NULL}
#define M_LL(T,f)  {#f,T_LONGLONG,offsetof(T,f),0,NULL}
#define M_ULL(T,f) {#f,T_ULONGLONG,offsetof(T,f),0,NULL}
#define M_DBL(T,f) {#f,T_DOUBLE,offsetof(T,f),0,NULL}
#define M_BL(T,f)  {#f,T_BOOL,offsetof(T,f),0,NULL}
static const char B58_ALPHA[] = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"; static int8_t B58_MAP[256], B64_MAP[256];
static const uint8_t DISC_TRADE_EV[8]={0xbd,0xdb,0x7f,0xd3,0x4e,0xe6,0x61,0xee}, DISC_CREATE_EV[8]={0x1b,0x72,0xa9,0x4d,0xde,0xeb,0x63,0x76};
static const uint8_t DISC_COMPLETE_EV[8]={0x5f,0x72,0x61,0x9c,0xd4,0x2e,0x98,0x08}, DISC_MIG_EV[8]={0xbd,0xe9,0x5d,0xb9,0x5c,0x94,0xea,0x94};
static PyObject *g_empty_str, *g_unk_dev, *g_mig_auth, *g_bc_pda, *g_mig_pda, *g_leg_tok, *g_zero_pk, *g_ws_str, *g_ev_kinds[10];
static PyObject *g_s1_str, *g_s2_str, *g_s3_str, *g_gw_str, *g_fa_str, *g_shs_cls;
#define PK_CACHE_MASK 16383
static struct { uint8_t raw[32]; PyObject *str; } g_pk_cache[PK_CACHE_MASK + 1];
#define IX_CACHE_MASK 31
static struct { char buf[48]; uint8_t len; PyObject *str; } g_ix_cache[IX_CACHE_MASK + 1];
static inline double now_mono_sec(void) { struct timespec ts; clock_gettime(CLOCK_MONOTONIC, &ts); return (double)ts.tv_sec + (double)ts.tv_nsec * 1e-9; }
static void init_tables(void) { memset(B58_MAP, -1, 256); for (int i = 0; i < 58; i++) B58_MAP[(uint8_t)B58_ALPHA[i]] = (int8_t)i;
    memset(B64_MAP, -1, 256); const char *b64 = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    for (int i = 0; i < 64; i++) B64_MAP[(uint8_t)b64[i]] = (int8_t)i; B64_MAP[(uint8_t)'='] = -2; }
static PyObject *b58_encode_32_fast(const uint8_t *src) { int z = 0; while (z < 32 && src[z] == 0) z++; uint32_t d[10] = {0}; int dlen = 0;
    for (int i = 0; i < 32; i += 4) { uint64_t carry = ((uint64_t)src[i] << 24) | ((uint64_t)src[i+1] << 16) | ((uint64_t)src[i+2] << 8) | src[i+3]; int j = 0;
        for (; j < dlen || carry != 0; j++) { uint64_t cur = ((uint64_t)d[j] << 32) + carry; d[j] = (uint32_t)(cur % 656356768ULL); carry = cur / 656356768ULL; }
        dlen = j; } char tmp[52]; int tlen = 0; for (int j = 0; j < dlen; j++) { uint32_t v = d[j];
        for (int k = 0; k < 5; k++) { tmp[tlen++] = B58_ALPHA[v % 58]; v /= 58; if (j == dlen - 1 && v == 0) break; } }
    char out[52]; for (int i = 0; i < z; i++) out[i] = '1'; for (int i = 0; i < tlen; i++) out[z + i] = tmp[tlen - 1 - i];
    return PyUnicode_DecodeASCII(out, z + tlen, NULL); }
static PyObject *b58_encode_bytes(const uint8_t *src, Py_ssize_t len) { if (len == 32) return b58_encode_32_fast(src);
    Py_ssize_t z = 0; while (z < len && src[z] == 0) z++; int size = (int)((len - z) * 138 / 100 + 2), length = 0;
    uint8_t buf[128], *b58 = size <= 128 ? buf : (uint8_t *)PyMem_Malloc(size); if (!b58) return PyErr_NoMemory(); memset(b58, 0, size);
    for (Py_ssize_t i = z; i < len; i++) { int carry = src[i], j = 0;
        for (int k = size - 1; (carry != 0 || j < length) && k >= 0; k--, j++) { carry += 256 * b58[k]; b58[k] = (uint8_t)(carry % 58); carry /= 58; } length = j; }
    int it = size - length; while (it < size && b58[it] == 0) it++; int out_len = (int)z + (size - it);
    char out_s[140], *out = out_len <= 140 ? out_s : (char *)PyMem_Malloc(out_len); if (!out) { if (b58 != buf) PyMem_Free(b58); return PyErr_NoMemory(); }
    memset(out, '1', z); for (int i = (int)z; it < size; i++, it++) out[i] = B58_ALPHA[b58[it]]; PyObject *res = PyUnicode_DecodeASCII(out, out_len, NULL);
    if (out != out_s) PyMem_Free(out); if (b58 != buf) PyMem_Free(b58); return res; }
static inline PyObject *b58_cached_32(const uint8_t *raw32) {
    uint64_t a, b, c, d; memcpy(&a, raw32, 8); memcpy(&b, raw32+8, 8); memcpy(&c, raw32+16, 8); memcpy(&d, raw32+24, 8);
    if ((a | b | c | d) == 0) return Py_NewRef(g_zero_pk);
    uint32_t idx = (uint32_t)((((a * 0x9e3779b97f4a7c15ULL) ^ (b * 0xbf58476d1ce4e5b9ULL) ^ c ^ (d << 13)) >> 29) & PK_CACHE_MASK);
    if (g_pk_cache[idx].str && memcmp(g_pk_cache[idx].raw, raw32, 32) == 0) return Py_NewRef(g_pk_cache[idx].str);
    PyObject *s = b58_encode_32_fast(raw32); if (!s) return NULL; Py_XSETREF(g_pk_cache[idx].str, Py_NewRef(s)); memcpy(g_pk_cache[idx].raw, raw32, 32); return s; }
static inline PyObject *ix_cached_str(const uint8_t *p, uint32_t len) { if (len == 0) return Py_NewRef(g_empty_str);
    if (len > 48) return PyUnicode_DecodeUTF8((const char *)p, len, "replace");
    uint32_t h = len * 2654435761U; for (uint32_t i = 0; i < len; i++) h = (h ^ p[i]) * 16777619U; uint32_t idx = h & IX_CACHE_MASK;
    if (g_ix_cache[idx].str && g_ix_cache[idx].len == len && memcmp(g_ix_cache[idx].buf, p, len) == 0) return Py_NewRef(g_ix_cache[idx].str);
    PyObject *s = PyUnicode_DecodeUTF8((const char *)p, len, "replace"); if (!s) return NULL;
    Py_XSETREF(g_ix_cache[idx].str, Py_NewRef(s)); memcpy(g_ix_cache[idx].buf, p, len); g_ix_cache[idx].len = (uint8_t)len; return s; }
static PyObject *py_b58encode_any(PyObject *self, PyObject *arg) { Py_buffer v; if (PyObject_GetBuffer(arg, &v, PyBUF_SIMPLE) < 0) return NULL;
    PyObject *r = (v.len == 32) ? b58_cached_32((const uint8_t *)v.buf) : b58_encode_bytes((const uint8_t *)v.buf, v.len); PyBuffer_Release(&v); return r; }
static PyObject *py_b58decode(PyObject *self, PyObject *arg) {
    Py_ssize_t slen = 0, ones = 0; const char *s = PyUnicode_AsUTF8AndSize(arg, &slen); if (!s) return NULL; while (ones < slen && s[ones] == '1') ones++;
    int size = (int)((slen - ones) * 733 / 1000 + 2), length = 0; uint8_t buf[128], *b256 = size <= 128 ? buf : (uint8_t *)PyMem_Malloc(size);
    if (!b256) return PyErr_NoMemory(); memset(b256, 0, size); for (Py_ssize_t i = ones; i < slen; i++) { int carry = B58_MAP[(uint8_t)s[i]], j = 0;
        if (carry < 0) { if (b256 != buf) PyMem_Free(b256); return PyErr_Format(PyExc_ValueError, "Invalid base58 char in %R", arg); }
        for (int k = size - 1; (carry != 0 || j < length) && k >= 0; k--, j++) { carry += 58 * b256[k]; b256[k] = (uint8_t)(carry & 0xFF); carry >>= 8; } length = j;
    } int it = size - length; while (it < size && b256[it] == 0) it++; PyObject *bo = PyBytes_FromStringAndSize(NULL, ones + (size - it));
    if (bo) { char *dst = PyBytes_AS_STRING(bo); memset(dst, 0, ones); memcpy(dst + ones, b256 + it, size - it); } if (b256 != buf) PyMem_Free(b256); return bo; }
typedef struct { PyObject_HEAD
    PyObject *clock_fn; double _last_heartbeat_ms; long long max_lag_ms, reconnect_count, decoded_events_count; char connected, _custom_clock; } CircuitBreakerObj;
static inline double cb_now_ms(CircuitBreakerObj *c) { if (!c->_custom_clock) return now_mono_sec() * 1000.0;
    PyObject *r = PyObject_CallNoArgs(c->clock_fn); if (!r) { PyErr_Clear(); return now_mono_sec() * 1000.0; }
    double v = PyFloat_AsDouble(r); Py_DECREF(r); return v; } static int CB_init(CircuitBreakerObj *c, PyObject *args, PyObject *kwds) {
    static char *kw[] = {"max_lag_ms", "clock_ms_fn", NULL}; long long ml = 1500; PyObject *cf = Py_None;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "|LO", kw, &ml, &cf)) return -1;
    c->max_lag_ms = ml; c->connected = 1; c->reconnect_count = c->decoded_events_count = 0;
    c->_custom_clock = (cf && cf != Py_None); Py_XSETREF(c->clock_fn, Py_NewRef(cf ? cf : Py_None)); c->_last_heartbeat_ms = cb_now_ms(c); return 0; }
static void CB_dealloc(CircuitBreakerObj *c) { Py_XDECREF(c->clock_fn); Py_TYPE(c)->tp_free((PyObject *)c); }
static PyObject *cb_record_hb(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) {
    c->_last_heartbeat_ms = (n > 0 && a[0] != Py_None) ? PyFloat_AsDouble(a[0]) : cb_now_ms(c); c->connected = 1; Py_RETURN_NONE; }
static PyObject *cb_mark_disc(CircuitBreakerObj *c, PyObject *Py_UNUSED(i)) { c->connected = 0; c->reconnect_count++; Py_RETURN_NONE; }
static inline double cb_lag_val(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) {
    double now = (n > 0 && a[0] != Py_None) ? (PyFloat_CheckExact(a[0]) ? PyFloat_AS_DOUBLE(a[0]) : PyFloat_AsDouble(a[0])) : cb_now_ms(c);
    double d = now - c->_last_heartbeat_ms; return d > 0.0 ? d : 0.0; }
static PyObject *cb_cur_lag(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) { return PyFloat_FromDouble(cb_lag_val(c, a, n)); }
static PyObject *cb_can_open(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) { return PyBool_FromLong(c->connected && cb_lag_val(c, a, n) <= (double)c->max_lag_ms); }
static PyObject *cb_use_fb(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) { return PyBool_FromLong(!c->connected || cb_lag_val(c, a, n) > (double)c->max_lag_ms); }
static PyObject *cb_snapshot(CircuitBreakerObj *c, PyObject *const *a, Py_ssize_t n) { double lag = round(cb_lag_val(c, a, n) * 100.0) / 100.0;
    PyObject *co = PyBool_FromLong(c->connected), *hl = PyBool_FromLong(!c->connected || lag > (double)c->max_lag_ms);
    PyObject *r = PyObject_CallFunction(g_shs_cls, "OdOOLL", co, lag, hl, hl, c->reconnect_count, c->decoded_events_count); Py_DECREF(co); Py_DECREF(hl); return r; }
static PyMemberDef CB_members[] = { M_DBL(CircuitBreakerObj,_last_heartbeat_ms), M_LL(CircuitBreakerObj,max_lag_ms), M_LL(CircuitBreakerObj,reconnect_count),
    M_LL(CircuitBreakerObj,decoded_events_count), M_BL(CircuitBreakerObj,connected), M_BL(CircuitBreakerObj,_custom_clock), {NULL} };
static PyMethodDef CB_methods[] = {
    {"record_heartbeat",(PyCFunction)(void(*)(void))cb_record_hb,METH_FASTCALL,NULL}, {"mark_disconnected",(PyCFunction)cb_mark_disc,METH_NOARGS,NULL},
    {"current_lag_ms",(PyCFunction)(void(*)(void))cb_cur_lag,METH_FASTCALL,NULL}, {"can_open_new_positions",(PyCFunction)(void(*)(void))cb_can_open,METH_FASTCALL,NULL},
    {"should_use_fallback_rpc_for_exits",(PyCFunction)(void(*)(void))cb_use_fb,METH_FASTCALL,NULL}, {"snapshot",(PyCFunction)(void(*)(void))cb_snapshot,METH_FASTCALL,NULL}, {NULL}
}; static PyTypeObject CircuitBreakerType = {
    PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.StreamCircuitBreaker", .tp_basicsize = sizeof(CircuitBreakerObj),
    .tp_flags = Py_TPFLAGS_DEFAULT, .tp_new = PyType_GenericNew, .tp_init = (initproc)CB_init, .tp_dealloc = (destructor)CB_dealloc,
    .tp_members = CB_members, .tp_methods = CB_methods, };
typedef struct { PyObject_HEAD
    PyObject *mint, *tx_sig, *trader_wallet, *caller, *receiver, *ori_sender, *creator, *quote_mint, *token_program, *ix_name, *source, *token_name, *token_symbol;
    long long slot, block_time, seq_order, raw_lamports, raw_token_units, gas_lamports, virtual_sol_reserves_lamports, virtual_token_reserves_raw, fee_bps_total, buyback_bps;
    unsigned long long quote_amount_raw, virtual_quote_reserves_raw, real_quote_reserves_raw;
    double sol_amount, token_amount_ui, real_token_reserves_ui, precomputed_price_sol_per_m, precomputed_vwap_sol_per_m, precomputed_curve_pct;
    int kind; int8_t precomputed_is_valid_swap; char is_outer_pool_hint, is_cashback, is_mayhem; } ChainEventObj;
static PyTypeObject ChainEventType; static ChainEventObj *g_ev_free[256]; static int g_ev_free_n = 0;
static inline void set_str_def(PyObject **slot, PyObject *val) { PyObject *v = val ? val : g_empty_str; Py_INCREF(v); Py_XSETREF(*slot, v); }
static ChainEventObj *alloc_blank_event(void) { ChainEventObj *e = (g_ev_free_n > 0) ? g_ev_free[--g_ev_free_n] : PyObject_New(ChainEventObj, &ChainEventType);
    if (!e) return NULL; if (Py_REFCNT(e) == 0) _Py_NewReference((PyObject *)e); PyObject **p = &e->mint; for (int i = 0; i < 13; i++) p[i] = Py_NewRef(g_empty_str);
    memset(&e->slot, 0, sizeof(ChainEventObj) - offsetof(ChainEventObj, slot)); e->kind = 1; e->gas_lamports = 5000; e->precomputed_is_valid_swap = -1;
    e->real_token_reserves_ui = e->precomputed_price_sol_per_m = e->precomputed_vwap_sol_per_m = e->precomputed_curve_pct = NAN; return e; }
static void ChainEvent_dealloc(ChainEventObj *e) { PyObject **p = &e->mint; for (int i = 0; i < 13; i++) Py_CLEAR(p[i]);
    if (Py_TYPE(e) == &ChainEventType && g_ev_free_n < 256) g_ev_free[g_ev_free_n++] = e; else Py_TYPE(e)->tp_free((PyObject *)e); }
static int parse_opt_dbl(PyObject *o, double *dst) { if (!o || o == Py_None) { *dst = NAN; return 0; }
    double v = PyFloat_AsDouble(o); if (v == -1.0 && PyErr_Occurred()) return -1; *dst = v; return 0; }
static int ChainEvent_init(ChainEventObj *s, PyObject *args, PyObject *kwds) {
    static char *kw[] = {"mint","kind","slot","block_time","seq_order","tx_sig","sol_amount","token_amount_ui","raw_lamports","raw_token_units",
        "trader_wallet","caller","receiver","ori_sender","gas_lamports","real_token_reserves_ui","is_outer_pool_hint","precomputed_price_sol_per_m",
        "precomputed_vwap_sol_per_m","precomputed_curve_pct","precomputed_is_valid_swap","virtual_sol_reserves_lamports","virtual_token_reserves_raw",
        "fee_bps_total","buyback_bps","creator","quote_mint","quote_amount_raw","virtual_quote_reserves_raw","real_quote_reserves_raw",
        "token_program","is_cashback","is_mayhem","ix_name","source","token_name","token_symbol",NULL};
    PyObject *m=NULL,*ko=NULL,*sg=NULL,*tw=NULL,*ca=NULL,*rc=NULL,*or_=NULL,*rr=Py_None,*pp=Py_None,*pv=Py_None,*pc=Py_None,*piv=Py_None,*cr=NULL,*qm=NULL,*tp=NULL,*ix=NULL,*sr=NULL,*tn=NULL,*ts=NULL;
    int oh=0,cb=0,mh=0; if (!PyArg_ParseTupleAndKeywords(args, kwds, "OOLL|LOddLLOOOOLOpOOOOLLLLOO" "KKKOppOOOO", kw,
            &m,&ko,&s->slot,&s->block_time,&s->seq_order,&sg,&s->sol_amount,&s->token_amount_ui,&s->raw_lamports,&s->raw_token_units,
            &tw,&ca,&rc,&or_,&s->gas_lamports,&rr,&oh,&pp,&pv,&pc,&piv,&s->virtual_sol_reserves_lamports,&s->virtual_token_reserves_raw,
            &s->fee_bps_total,&s->buyback_bps,&cr,&qm,&s->quote_amount_raw,&s->virtual_quote_reserves_raw,&s->real_quote_reserves_raw,&tp,&cb,&mh,&ix,&sr,&tn,&ts)) return -1;
    long k = PyLong_AsLong(ko); if (k == -1 && PyErr_Occurred()) return -1;
    s->kind = (int)k; s->is_outer_pool_hint = (char)oh; s->is_cashback = (char)cb; s->is_mayhem = (char)mh;
    PyObject *vals[13] = {m,sg,tw,ca,rc,or_,cr,qm,tp,ix,sr,tn,ts}, **dst = &s->mint; for (int i = 0; i < 13; i++) set_str_def(&dst[i], vals[i]);
    if (parse_opt_dbl(rr,&s->real_token_reserves_ui)<0 || parse_opt_dbl(pp,&s->precomputed_price_sol_per_m)<0
        || parse_opt_dbl(pv,&s->precomputed_vwap_sol_per_m)<0 || parse_opt_dbl(pc,&s->precomputed_curve_pct)<0) return -1;
    s->precomputed_is_valid_swap = (piv == Py_None) ? -1 : (int8_t)(PyObject_IsTrue(piv) > 0); return 0; }
static PyObject *ChainEvent_new(PyTypeObject *t, PyObject *a, PyObject *k) { return (PyObject *)alloc_blank_event(); }
static PyObject *ce_get_kind(ChainEventObj *e, void *c) { return (e->kind>=1 && e->kind<=9 && g_ev_kinds[e->kind]) ? Py_NewRef(g_ev_kinds[e->kind]) : PyLong_FromLong(e->kind); }
static int ce_set_kind(ChainEventObj *e, PyObject *v, void *c) { long k = PyLong_AsLong(v); if (k==-1 && PyErr_Occurred()) return -1; e->kind=(int)k; return 0; }
#define OPT_DBL_GS(nm, fld) \
    static PyObject *ce_g_##nm(ChainEventObj *e, void *c) { return isnan(e->fld) ? Py_NewRef(Py_None) : PyFloat_FromDouble(e->fld); } \
    static int ce_s_##nm(ChainEventObj *e, PyObject *v, void *c) { return parse_opt_dbl(v, &e->fld); }
OPT_DBL_GS(rr, real_token_reserves_ui) OPT_DBL_GS(pp, precomputed_price_sol_per_m) OPT_DBL_GS(pv, precomputed_vwap_sol_per_m) OPT_DBL_GS(pc, precomputed_curve_pct)
static PyObject *ce_g_piv(ChainEventObj *e, void *c) { return e->precomputed_is_valid_swap < 0 ? Py_NewRef(Py_None) : PyBool_FromLong(e->precomputed_is_valid_swap); }
static int ce_s_piv(ChainEventObj *e, PyObject *v, void *c) { e->precomputed_is_valid_swap = (!v || v == Py_None) ? -1 : (int8_t)(PyObject_IsTrue(v) > 0); return 0; }
static PyMemberDef ChainEvent_members[] = {
    M_OBJ(ChainEventObj,mint), M_OBJ(ChainEventObj,tx_sig), M_LL(ChainEventObj,slot), M_LL(ChainEventObj,block_time), M_LL(ChainEventObj,seq_order),
    M_DBL(ChainEventObj,sol_amount), M_DBL(ChainEventObj,token_amount_ui), M_LL(ChainEventObj,raw_lamports), M_LL(ChainEventObj,raw_token_units),
    M_OBJ(ChainEventObj,trader_wallet), M_OBJ(ChainEventObj,caller), M_OBJ(ChainEventObj,receiver), M_OBJ(ChainEventObj,ori_sender), M_LL(ChainEventObj,gas_lamports),
    M_BL(ChainEventObj,is_outer_pool_hint), M_BL(ChainEventObj,is_cashback), M_BL(ChainEventObj,is_mayhem), M_OBJ(ChainEventObj,creator),
    M_LL(ChainEventObj,virtual_sol_reserves_lamports), M_LL(ChainEventObj,virtual_token_reserves_raw), M_LL(ChainEventObj,fee_bps_total), M_LL(ChainEventObj,buyback_bps),
    M_OBJ(ChainEventObj,quote_mint), M_ULL(ChainEventObj,quote_amount_raw), M_ULL(ChainEventObj,virtual_quote_reserves_raw), M_ULL(ChainEventObj,real_quote_reserves_raw),
    M_OBJ(ChainEventObj,token_program), M_OBJ(ChainEventObj,ix_name), M_OBJ(ChainEventObj,source), M_OBJ(ChainEventObj,token_name), M_OBJ(ChainEventObj,token_symbol), {NULL}
}; static PyGetSetDef ChainEvent_getset[] = {
    {"kind",(getter)ce_get_kind,(setter)ce_set_kind,NULL,NULL}, {"real_token_reserves_ui",(getter)ce_g_rr,(setter)ce_s_rr,NULL,NULL},
    {"precomputed_price_sol_per_m",(getter)ce_g_pp,(setter)ce_s_pp,NULL,NULL}, {"precomputed_vwap_sol_per_m",(getter)ce_g_pv,(setter)ce_s_pv,NULL,NULL},
    {"precomputed_curve_pct",(getter)ce_g_pc,(setter)ce_s_pc,NULL,NULL}, {"precomputed_is_valid_swap",(getter)ce_g_piv,(setter)ce_s_piv,NULL,NULL}, {NULL} };
static PyTypeObject ChainEventType = { PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.ChainEvent", .tp_basicsize = sizeof(ChainEventObj),
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE, .tp_new = ChainEvent_new, .tp_init = (initproc)ChainEvent_init,
    .tp_dealloc = (destructor)ChainEvent_dealloc, .tp_members = ChainEvent_members, .tp_getset = ChainEvent_getset, };
typedef struct { PyObject_HEAD
    PyObject *signature, *_logs, *fee_lamports, *source, *pre_token_balances, *post_token_balances, *_predecoded, *_raw_msg;
    long long slot, block_time; Py_ssize_t _logs_off; int _n_logs; double recv_mono; } RawEnvObj; static PyTypeObject RawEnvType;
static RawEnvObj *g_env_free[64]; static int g_env_free_n = 0;
static RawEnvObj *alloc_raw_env(void) { RawEnvObj *e = (g_env_free_n > 0) ? g_env_free[--g_env_free_n] : PyObject_New(RawEnvObj, &RawEnvType); if (!e) return NULL;
    if (Py_REFCNT(e) == 0) _Py_NewReference((PyObject *)e);
    e->signature = Py_NewRef(g_empty_str); e->_logs = Py_NewRef(Py_None); e->fee_lamports = Py_NewRef(Py_None);
    e->source = Py_NewRef(g_empty_str); e->pre_token_balances = Py_NewRef(Py_None); e->post_token_balances = Py_NewRef(Py_None);
    e->_predecoded = Py_NewRef(Py_None); e->_raw_msg = Py_NewRef(Py_None); e->slot = e->block_time = 0; e->_logs_off = 0; e->_n_logs = 0; e->recv_mono = 0.0;
    return e; } static void RawEnv_dealloc(RawEnvObj *e) { PyObject **p = &e->signature; for (int i = 0; i < 8; i++) Py_CLEAR(p[i]);
    if (Py_TYPE(e) == &RawEnvType && g_env_free_n < 64) g_env_free[g_env_free_n++] = e; else Py_TYPE(e)->tp_free((PyObject *)e); }
static PyObject *RawEnv_new(PyTypeObject *t, PyObject *a, PyObject *k) { return (PyObject *)alloc_raw_env(); }
static int RawEnv_init(RawEnvObj *e, PyObject *args, PyObject *kwds) {
    static char *kw[] = {"slot","signature","logs","fee_lamports","source","recv_mono","block_time","pre_token_balances","post_token_balances","_predecoded",NULL};
    PyObject *sig, *logs, *fee, *src, *pre = NULL, *post = NULL, *pd = NULL;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "LOOOOd|LOOO", kw, &e->slot, &sig, &logs, &fee, &src, &e->recv_mono, &e->block_time, &pre, &post, &pd)) return -1;
    Py_SETREF(e->signature, Py_NewRef(sig)); Py_SETREF(e->_logs, Py_NewRef(logs)); Py_SETREF(e->fee_lamports, Py_NewRef(fee)); Py_SETREF(e->source, Py_NewRef(src));
    e->_n_logs = PyList_Check(logs) ? (int)PyList_GET_SIZE(logs) : 0; Py_SETREF(e->pre_token_balances, pre ? Py_NewRef(pre) : PyList_New(0));
    Py_SETREF(e->post_token_balances, post ? Py_NewRef(post) : PyList_New(0)); Py_SETREF(e->_predecoded, Py_NewRef(pd ? pd : Py_None)); return 0; }
static PyObject *re_get_logs(RawEnvObj *e, void *c) { if (e->_logs == Py_None) { PyObject *lst = PyList_New(0); if (e->_raw_msg != Py_None) {
            const char *s = NULL; Py_ssize_t n = 0; if (PyBytes_Check(e->_raw_msg)) { s = PyBytes_AS_STRING(e->_raw_msg); n = PyBytes_GET_SIZE(e->_raw_msg); }
            else if (PyUnicode_Check(e->_raw_msg)) s = PyUnicode_AsUTF8AndSize(e->_raw_msg, &n); if (s && e->_logs_off < n) {
                const char *p = s + e->_logs_off, *end = s + n; while (p < end) { while (p < end && ((uint8_t)*p <= ' ' || *p == ',')) p++;
                    if (p >= end || *p == ']' || *p != '"') break; const char *ls = ++p; while (p < end && *p != '"') { if (*p == '\\' && p + 1 < end) p++; p++; }
                    if (p >= end) break; PyObject *it = PyUnicode_DecodeUTF8(ls, p - ls, "replace"); if (it) { PyList_Append(lst, it); Py_DECREF(it); } p++; } }
            Py_SETREF(e->_raw_msg, Py_NewRef(Py_None)); } Py_SETREF(e->_logs, lst); } return Py_NewRef(e->_logs); }
static int re_set_logs(RawEnvObj *e, PyObject *v, void *c) { Py_SETREF(e->_logs, Py_NewRef(v ? v : Py_None)); e->_n_logs = (v && PyList_Check(v)) ? (int)PyList_GET_SIZE(v) : 0; return 0; }
static PyObject *re_get_pre(RawEnvObj *e, void *c) { if (e->pre_token_balances == Py_None) Py_SETREF(e->pre_token_balances, PyList_New(0)); return Py_NewRef(e->pre_token_balances); }
static int re_set_pre(RawEnvObj *e, PyObject *v, void *c) { Py_SETREF(e->pre_token_balances, Py_NewRef(v ? v : Py_None)); return 0; }
static PyObject *re_get_post(RawEnvObj *e, void *c) { if (e->post_token_balances == Py_None) Py_SETREF(e->post_token_balances, PyList_New(0)); return Py_NewRef(e->post_token_balances); }
static int re_set_post(RawEnvObj *e, PyObject *v, void *c) { Py_SETREF(e->post_token_balances, Py_NewRef(v ? v : Py_None)); return 0; }
static PyMemberDef RawEnv_members[] = { M_LL(RawEnvObj,slot), M_OBJ(RawEnvObj,signature), M_OBJ(RawEnvObj,fee_lamports),
    M_OBJ(RawEnvObj,source), M_DBL(RawEnvObj,recv_mono), M_LL(RawEnvObj,block_time), M_OBJ(RawEnvObj,_predecoded), {NULL} }; static PyGetSetDef RawEnv_getset[] = {
    {"logs",(getter)re_get_logs,(setter)re_set_logs,NULL,NULL},
    {"pre_token_balances",(getter)re_get_pre,(setter)re_set_pre,NULL,NULL}, {"post_token_balances",(getter)re_get_post,(setter)re_set_post,NULL,NULL}, {NULL} };
static PyTypeObject RawEnvType = { PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.RawTxEnvelope", .tp_basicsize = sizeof(RawEnvObj),
    .tp_flags = Py_TPFLAGS_DEFAULT, .tp_new = RawEnv_new, .tp_init = (initproc)RawEnv_init, .tp_dealloc = (destructor)RawEnv_dealloc,
    .tp_members = RawEnv_members, .tp_getset = RawEnv_getset, };
typedef struct { PyObject_HEAD char is_valid_inner_swap, is_outer_pool_swap, migration_just_triggered, insider_sell_just_fired, zero_buy_dump_just_fired; } TickResObj;
static int TickRes_init(TickResObj *s, PyObject *args, PyObject *kwds) {
    static char *kw[] = {"is_valid_inner_swap","is_outer_pool_swap","migration_just_triggered","insider_sell_just_fired","zero_buy_dump_just_fired",NULL};
    int a=0,b=0,c=0,d=0,e=0; if (!PyArg_ParseTupleAndKeywords(args, kwds, "|ppppp", kw, &a,&b,&c,&d,&e)) return -1;
    s->is_valid_inner_swap=(char)a; s->is_outer_pool_swap=(char)b; s->migration_just_triggered=(char)c; s->insider_sell_just_fired=(char)d; s->zero_buy_dump_just_fired=(char)e;
    return 0; } static PyMemberDef TickRes_members[] = {
    M_BL(TickResObj,is_valid_inner_swap), M_BL(TickResObj,is_outer_pool_swap), M_BL(TickResObj,migration_just_triggered),
    M_BL(TickResObj,insider_sell_just_fired), M_BL(TickResObj,zero_buy_dump_just_fired), {NULL} }; static PyTypeObject TickResType = {
    PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.TickUpdateResult", .tp_basicsize = sizeof(TickResObj),
    .tp_flags = Py_TPFLAGS_DEFAULT, .tp_new = PyType_GenericNew, .tp_init = (initproc)TickRes_init, .tp_members = TickRes_members, };
static Py_ssize_t fast_b64_decode(const char *src, Py_ssize_t slen, uint8_t *dst, Py_ssize_t cap) { while (slen > 0 && (uint8_t)src[slen - 1] <= ' ') slen--;
    while (slen > 0 && (uint8_t)src[0] <= ' ') { src++; slen--; } Py_ssize_t i = 0, out = 0; for (; i + 4 <= slen && out + 3 <= cap; i += 4) {
        int8_t a = B64_MAP[(uint8_t)src[i]], b = B64_MAP[(uint8_t)src[i+1]], c = B64_MAP[(uint8_t)src[i+2]], d = B64_MAP[(uint8_t)src[i+3]];
        if ((a | b | c | d) < 0) break; uint32_t v = ((uint32_t)a << 18) | ((uint32_t)b << 12) | ((uint32_t)c << 6) | (uint32_t)d;
        dst[out] = (uint8_t)(v >> 16); dst[out+1] = (uint8_t)(v >> 8); dst[out+2] = (uint8_t)v; out += 3; } uint32_t acc = 0; int bits = 0; for (; i < slen; i++) {
        int8_t v = B64_MAP[(uint8_t)src[i]]; if (v == -2) break; if (v < 0) return -1; acc = (acc << 6) | (uint32_t)v; bits += 6;
        if (bits >= 8) { bits -= 8; if (out >= cap) return -1; dst[out++] = (uint8_t)((acc >> bits) & 0xFF); } } return out; }
static inline uint32_t rd_u32(const uint8_t *p) { uint32_t v; memcpy(&v, p, 4); return v; }
static inline uint64_t rd_u64(const uint8_t *p) { uint64_t v; memcpy(&v, p, 8); return v; }
static inline int64_t  rd_i64(const uint8_t *p) { int64_t v;  memcpy(&v, p, 8); return v; }
static ChainEventObj *decode_raw_anchor(const uint8_t *raw, Py_ssize_t len, long long slot, long long btime, PyObject *tx_sig, long long gas, long long seq) {
    if (len < 16) return NULL; if (memcmp(raw, DISC_TRADE_EV, 8) == 0 && len >= 97) { ChainEventObj *ev = alloc_blank_event(); if (!ev) return NULL;
        PyObject *mint = b58_cached_32(raw + 8), *user = b58_cached_32(raw + 57);
        if (!mint || !user) { Py_XDECREF(mint); Py_XDECREF(user); Py_DECREF(ev); return NULL; }
        uint64_t sol_lam = rd_u64(raw + 40), tok_raw = rd_u64(raw + 48); int64_t ev_ts = rd_i64(raw + 89);
        Py_SETREF(ev->mint, mint); ev->kind = raw[56] ? 1 : 2; ev->slot = slot; ev->block_time = ev_ts > 0 ? ev_ts : btime; ev->seq_order = seq;
        if (tx_sig) Py_SETREF(ev->tx_sig, Py_NewRef(tx_sig)); ev->sol_amount = (double)sol_lam * 1e-9; ev->token_amount_ui = (double)tok_raw * 1e-6;
        ev->raw_lamports = (long long)sol_lam; ev->raw_token_units = (long long)tok_raw;
        Py_SETREF(ev->trader_wallet, Py_NewRef(user)); Py_SETREF(ev->caller, Py_NewRef(user)); Py_SETREF(ev->ori_sender, user); ev->gas_lamports = gas;
        if (len < 129) return ev; ev->virtual_sol_reserves_lamports = (long long)rd_u64(raw + 97); ev->virtual_token_reserves_raw = (long long)rd_u64(raw + 105);
        ev->real_token_reserves_ui = (double)rd_u64(raw + 121) * 1e-6; Py_ssize_t off = 129; if (off + 96 > len) return ev;
        off += 32; uint64_t fee_bps = rd_u64(raw + off); off += 16;
        PyObject *cr = b58_cached_32(raw + off); off += 32; if (cr) Py_SETREF(ev->creator, cr); else PyErr_Clear();
        ev->fee_bps_total = (long long)(fee_bps + rd_u64(raw + off)); off += 16; if (off + 37 > len) return ev;
        off += 33; uint32_t ix_len = rd_u32(raw + off); off += 4; if (ix_len > 512 || off + (Py_ssize_t)ix_len > len) return ev;
        PyObject *ixs = ix_cached_str(raw + off, ix_len); if (ixs) Py_SETREF(ev->ix_name, ixs); else PyErr_Clear(); off += ix_len; if (off + 33 > len) return ev;
        ev->is_mayhem = raw[off] != 0; ev->is_cashback = rd_u64(raw + off + 1) > 0; ev->buyback_bps = (long long)rd_u64(raw + off + 17); off += 33;
        if (off + 4 > len) return ev; uint32_t n_sh = rd_u32(raw + off); off += 4; if (n_sh > 64 || off + (Py_ssize_t)(34 * n_sh) + 32 > len) return ev;
        off += 34 * n_sh; PyObject *qm = b58_cached_32(raw + off); if (qm) Py_SETREF(ev->quote_mint, qm); off += 32;
        if (off + 24 <= len) { ev->quote_amount_raw = rd_u64(raw + off); ev->virtual_quote_reserves_raw = rd_u64(raw + off + 8); ev->real_quote_reserves_raw = rd_u64(raw + off + 16); }
        return ev; } if (memcmp(raw, DISC_CREATE_EV, 8) == 0) { Py_ssize_t off = 8; const char *sp[3]; uint32_t sl[3]; for (int i = 0; i < 3; i++) {
            if (off + 4 > len) return NULL; uint32_t n = rd_u32(raw + off); off += 4; if (n > 512 || off + (Py_ssize_t)n > len) return NULL;
            sp[i] = (const char *)(raw + off); sl[i] = n; off += n; } if (off + 168 > len) return NULL;
        PyObject *mint = b58_cached_32(raw + off), *user = b58_cached_32(raw + off + 64), *creator = b58_cached_32(raw + off + 96); off += 128;
        int64_t ts = rd_i64(raw + off); uint64_t v_tok = rd_u64(raw + off + 8), v_sol = rd_u64(raw + off + 16), sup = rd_u64(raw + off + 32); off += 40;
        ChainEventObj *ev = alloc_blank_event();
        if (!ev || !mint || !user || !creator) { Py_XDECREF(mint); Py_XDECREF(user); Py_XDECREF(creator); Py_XDECREF(ev); return NULL; }
        Py_SETREF(ev->mint, Py_NewRef(mint)); Py_SETREF(ev->receiver, mint);
        ev->kind = 8; ev->slot = slot; ev->block_time = ts > 0 ? ts : btime; ev->seq_order = seq; if (tx_sig) Py_SETREF(ev->tx_sig, Py_NewRef(tx_sig));
        ev->token_amount_ui = (double)sup * 1e-6; ev->raw_token_units = (long long)sup;
        Py_SETREF(ev->trader_wallet, Py_NewRef(user)); Py_SETREF(ev->caller, Py_NewRef(user)); Py_SETREF(ev->ori_sender, user); Py_SETREF(ev->creator, creator);
        ev->gas_lamports = gas; ev->virtual_sol_reserves_lamports = (long long)v_sol; ev->virtual_token_reserves_raw = (long long)v_tok; char nbuf[256];
        for (int k = 0; k < 2; k++) { uint32_t nl = 0, st = 0, cap_l = k == 0 ? 64 : 24;
            for (uint32_t j = 0; j < sl[k] && nl < 250; j++) if (sp[k][j] != '\0') nbuf[nl++] = sp[k][j]; while (st < nl && (uint8_t)nbuf[st] <= ' ') st++;
            while (nl > st && (uint8_t)nbuf[nl - 1] <= ' ') nl--; if (nl - st > cap_l) nl = st + cap_l;
            PyObject *so = PyUnicode_DecodeUTF8(nbuf + st, nl - st, "replace");
            if (so) { if (k == 0) Py_SETREF(ev->token_name, so); else Py_SETREF(ev->token_symbol, so); } } if (off + 66 <= len) {
            PyObject *tp = b58_cached_32(raw + off); if (tp) Py_SETREF(ev->token_program, tp);
            ev->is_mayhem = raw[off + 32] != 0; ev->is_cashback = raw[off + 33] != 0;
            PyObject *qm = b58_cached_32(raw + off + 34); if (qm) Py_SETREF(ev->quote_mint, qm); } else Py_SETREF(ev->token_program, Py_NewRef(g_leg_tok));
        return ev; } int is_comp = (memcmp(raw, DISC_COMPLETE_EV, 8) == 0 && len >= 112), is_mig = (!is_comp && memcmp(raw, DISC_MIG_EV, 8) == 0 && len >= 136);
    if (is_comp || is_mig) { ChainEventObj *ev = alloc_blank_event(); if (!ev) return NULL; PyObject *user = b58_cached_32(raw + 8), *mint = b58_cached_32(raw + 40);
        int64_t ev_ts = rd_i64(raw + (is_comp ? 104 : 128)); uint64_t m_amt = is_mig ? rd_u64(raw + 72) : 0;
        Py_SETREF(ev->mint, mint); ev->kind = 3; ev->slot = slot; ev->block_time = ev_ts > 0 ? ev_ts : btime; ev->seq_order = seq;
        if (tx_sig) Py_SETREF(ev->tx_sig, Py_NewRef(tx_sig)); ev->token_amount_ui = m_amt > 0 ? (double)m_amt * 1e-6 : 206900000.0;
        Py_SETREF(ev->trader_wallet, Py_NewRef(g_mig_auth)); Py_SETREF(ev->ori_sender, Py_NewRef(g_mig_auth));
        Py_SETREF(ev->caller, Py_NewRef(is_comp ? g_bc_pda : g_mig_pda)); Py_SETREF(ev->receiver, user); ev->gas_lamports = gas;
        Py_ssize_t qoff = is_comp ? 112 : 168; if (len >= qoff + 32) { PyObject *qm = b58_cached_32(raw + qoff); if (qm) Py_SETREF(ev->quote_mint, qm); } return ev;
    } return NULL; }
static PyObject *py_decode_anchor_log(PyObject *self, PyObject *args, PyObject *kwds) {
    static char *kw[] = {"b64_payload","slot","block_time","tx_sig","gas_lamports","seq_order",NULL};
    PyObject *b64_o, *tx_sig = NULL; long long slot, btime, gas = 5000, seq = 0;
    if (!PyArg_ParseTupleAndKeywords(args, kwds, "OLL|OLL", kw, &b64_o, &slot, &btime, &tx_sig, &gas, &seq)) return NULL;
    Py_ssize_t slen = 0; const char *s = PyUnicode_Check(b64_o) ? PyUnicode_AsUTF8AndSize(b64_o, &slen) : NULL; if (!s) return NULL;
    uint8_t raw[2048]; Py_ssize_t rlen = fast_b64_decode(s, slen, raw, sizeof(raw)); if (rlen < 16) Py_RETURN_NONE;
    ChainEventObj *ev = decode_raw_anchor(raw, rlen, slot, btime, tx_sig, gas, seq); return ev ? (PyObject *)ev : (PyErr_Occurred() ? NULL : Py_NewRef(Py_None)); }
typedef struct { ChainEventObj *stk[16]; PyObject *ovf; int n; } EvSink; static inline void sink_push(EvSink *sk, ChainEventObj *ev) {
    if (!sk->ovf && sk->n < 16) sk->stk[sk->n++] = ev; else {
        if (!sk->ovf) { sk->ovf = PyList_New(sk->n); for (int i = 0; i < sk->n; i++) PyList_SET_ITEM(sk->ovf, i, (PyObject *)sk->stk[i]); }
        PyList_Append(sk->ovf, (PyObject *)ev); Py_DECREF(ev); } } static inline PyObject *sink_finish(EvSink *sk) { if (sk->ovf) return sk->ovf;
    PyObject *l = PyList_New(sk->n); if (!l) { for (int i = 0; i < sk->n; i++) Py_DECREF(sk->stk[i]); return NULL; }
    for (int i = 0; i < sk->n; i++) PyList_SET_ITEM(l, i, (PyObject *)sk->stk[i]); return l; }
static inline void sink_abort(EvSink *sk) { if (sk->ovf) Py_DECREF(sk->ovf); else for (int i = 0; i < sk->n; i++) Py_DECREF(sk->stk[i]); }
static inline void process_raw_log_slice(
    const char *s, Py_ssize_t llen, const char *exp_pid, Py_ssize_t exp_len, int req_ctx, const char **stack_ptr, Py_ssize_t *stack_len,
    int *sp, int *saw_inv, long long slot, long long fb_bt, PyObject *tx_sig, long long gas, long long *seq, PyObject *src_o, EvSink *sink
) { if (!s || llen < 14 || memcmp(s, "Program ", 8) != 0) return; char c8 = s[8]; if (c8 == 'l' && memcmp(s + 8, "log: ", 5) == 0) return;
    if (c8 == 'd' && memcmp(s + 8, "data: ", 6) == 0) {
        if ((*saw_inv || req_ctx) && (*sp <= 0 || stack_len[*sp - 1] != exp_len || memcmp(stack_ptr[*sp - 1], exp_pid, exp_len) != 0)) return;
        uint8_t raw[2048]; Py_ssize_t rlen = fast_b64_decode(s + 14, llen - 14, raw, sizeof(raw)); (*seq)++; if (rlen >= 16) {
            ChainEventObj *ev = decode_raw_anchor(raw, rlen, slot, fb_bt, tx_sig, gas, *seq);
            if (ev) { if (src_o) Py_SETREF(ev->source, Py_NewRef(src_o)); sink_push(sink, ev); } } return; }
    if ((c8 == 'c' && memcmp(s + 8, "consumption: ", 13) == 0) || (c8 == 'r' && memcmp(s + 8, "return: ", 8) == 0)) return; const char *p = s + 8, *end = s + llen;
    while (p < end && *p == ' ') p++; const char *pid_s = p; while (p < end && *p != ' ') p++; Py_ssize_t pid_l = p - pid_s; while (p < end && *p == ' ') p++;
    const char *verb_s = p; while (p < end && *p != ' ') p++; Py_ssize_t verb_l = p - verb_s; if (verb_l == 6 && memcmp(verb_s, "invoke", 6) == 0) {
        *saw_inv = 1; if (*sp < 64) { stack_ptr[*sp] = pid_s; stack_len[*sp] = pid_l; (*sp)++; }
    } else if (verb_l == 7 && (memcmp(verb_s, "success", 7) == 0 || memcmp(verb_s, "failed:", 7) == 0)) {
        if (*sp > 0 && stack_len[*sp - 1] == pid_l && memcmp(stack_ptr[*sp - 1], pid_s, pid_l) == 0) (*sp)--;
        else for (int i = *sp - 1; i >= 0; i--) if (stack_len[i] == pid_l && memcmp(stack_ptr[i], pid_s, pid_l) == 0) { *sp = i; break; } } }
static PyObject *py_decode_program_logs(PyObject *self, PyObject *const *args, Py_ssize_t nargs, PyObject *kwnames) {
    PyObject *logs_o=nargs>0?args[0]:NULL, *slot_o=nargs>1?args[1]:NULL, *tx_sig=nargs>2?args[2]:NULL, *gas_o=nargs>3?args[3]:Py_None;
    PyObject *fb_o=nargs>4?args[4]:NULL, *seq_o=nargs>5?args[5]:NULL, *src_o=nargs>6?args[6]:NULL, *exp_o=nargs>7?args[7]:NULL, *req_o=nargs>8?args[8]:NULL;
    if (kwnames) { for (Py_ssize_t i = 0, nkw = PyTuple_GET_SIZE(kwnames); i < nkw; i++) { PyObject *ko = PyTuple_GET_ITEM(kwnames, i), *v = args[nargs + i];
            Py_ssize_t kl = PyUnicode_GET_LENGTH(ko); Py_UCS4 c0 = kl > 0 ? PyUnicode_READ_CHAR(ko, 0) : 0;
            if (kl == 4 && c0 == 's') slot_o = v; else if (kl == 6 && c0 == 't') tx_sig = v;
            else if (kl == 19 && c0 == 'f') fb_o = v; else if (kl == 12 && c0 == 'g') gas_o = v;
            else if (kl == 9 && c0 == 's') seq_o = v; else if (kl == 6 && c0 == 's') src_o = v;
            else if (kl == 19 && c0 == 'e') exp_o = v; else if (kl == 23 && c0 == 'r') req_o = v; else if (kl == 4 && c0 == 'l') logs_o = v; } }
    if (!logs_o || !slot_o) { PyErr_SetString(PyExc_TypeError, "logs and slot required"); return NULL; }
    long long slot = PyLong_AsLongLong(slot_o), gas = (gas_o && gas_o != Py_None) ? PyLong_AsLongLong(gas_o) : 5000;
    long long fb_bt = fb_o ? PyLong_AsLongLong(fb_o) : 0, seq = seq_o ? PyLong_AsLongLong(seq_o) : 0; int req_ctx = req_o ? (PyObject_IsTrue(req_o) > 0) : 0;
    if (PyErr_Occurred()) return NULL; const char *exp_pid = PUMP_PID; Py_ssize_t exp_len = (Py_ssize_t)strlen(PUMP_PID);
    if (exp_o && PyUnicode_Check(exp_o)) { exp_pid = PyUnicode_AsUTF8AndSize(exp_o, &exp_len); if (!exp_pid) return NULL; } EvSink sink = {{0}, NULL, 0};
    const char *stack_ptr[64]; Py_ssize_t stack_len[64]; int sp = 0, saw_inv = 0; if (PyList_CheckExact(logs_o) || PyTuple_CheckExact(logs_o)) {
        Py_ssize_t n = PySequence_Fast_GET_SIZE(logs_o); PyObject **items = PySequence_Fast_ITEMS(logs_o);
        for (Py_ssize_t i = 0; i < n; i++) if (PyUnicode_Check(items[i])) { Py_ssize_t ll = 0; const char *ls = PyUnicode_AsUTF8AndSize(items[i], &ll);
            process_raw_log_slice(ls, ll, exp_pid, exp_len, req_ctx, stack_ptr, stack_len, &sp, &saw_inv, slot, fb_bt, tx_sig, gas, &seq, src_o, &sink); } } else {
        PyObject *it = PyObject_GetIter(logs_o), *item; if (!it) return NULL; while ((item = PyIter_Next(it))) {
            if (PyUnicode_Check(item)) { Py_ssize_t ll = 0; const char *ls = PyUnicode_AsUTF8AndSize(item, &ll); process_raw_log_slice(ls, ll, exp_pid, exp_len, req_ctx, stack_ptr, stack_len, &sp, &saw_inv, slot, fb_bt, tx_sig, gas, &seq, src_o, &sink); }
            Py_DECREF(item); } Py_DECREF(it); if (PyErr_Occurred()) { sink_abort(&sink); return NULL; } } return sink_finish(&sink); }
static PyObject *py_fast_parse_ws_logs(PyObject *self, PyObject *const *args, Py_ssize_t nargs) { if (nargs < 1) Py_RETURN_NONE;
    PyObject *arg = args[0], *src_o = nargs > 1 ? args[1] : g_ws_str; const char *s = NULL; Py_ssize_t n = 0;
    if (PyBytes_Check(arg)) { s = PyBytes_AS_STRING(arg); n = PyBytes_GET_SIZE(arg); } else if (PyUnicode_Check(arg)) s = PyUnicode_AsUTF8AndSize(arg, &n);
    if (!s || n < 30) Py_RETURN_NONE; const char *end = s + n, *par = (const char *)memmem(s, n, "\"params\"", 8); if (!par) Py_RETURN_NONE;
    const char *slotp = (const char *)memmem(par, end - par, "\"slot\"", 6); if (!slotp) Py_RETURN_NONE;
    const char *p = slotp + 6; while (p < end && (*p == ' ' || *p == ':')) p++; if (p >= end || *p < '0' || *p > '9') Py_RETURN_NONE;
    long long slot = 0; while (p < end && *p >= '0' && *p <= '9') slot = slot * 10 + (*p++ - '0'); const char *valp = slotp;
    const char *errp = (const char *)memmem(valp, end - valp, "\"err\"", 5); if (!errp) errp = (const char *)memmem(par, end - par, "\"err\"", 5);
    if (!errp) Py_RETURN_NONE; p = errp + 5; while (p < end && (*p == ' ' || *p == ':')) p++; if (end - p < 4 || memcmp(p, "null", 4) != 0) Py_RETURN_NONE;
    const char *sigp = (const char *)memmem(valp, end - valp, "\"signature\"", 11); if (!sigp) sigp = (const char *)memmem(par, end - par, "\"signature\"", 11);
    if (!sigp) Py_RETURN_NONE; p = sigp + 11; while (p < end && (*p == ' ' || *p == ':')) p++; if (p >= end || *p != '"') Py_RETURN_NONE;
    const char *sig_s = ++p; while (p < end && *p != '"' && *p != '\\') p++; if (p >= end || *p != '"') Py_RETURN_NONE; Py_ssize_t sig_l = p - sig_s;
    const char *logsp = (const char *)memmem(p, end - p, "\"logs\"", 6); if (!logsp) logsp = (const char *)memmem(par, end - par, "\"logs\"", 6);
    if (!logsp) Py_RETURN_NONE; p = logsp + 6; while (p < end && (*p == ' ' || *p == ':')) p++; if (p >= end || *p != '[') Py_RETURN_NONE;
    Py_ssize_t logs_off = (p + 1) - s; p++; PyObject *sig_o = PyUnicode_DecodeASCII(sig_s, sig_l, NULL); if (!sig_o) { PyErr_Clear(); Py_RETURN_NONE; }
    EvSink sink = {{0}, NULL, 0}; const char *stack_ptr[64]; Py_ssize_t stack_len[64]; int sp = 0, saw_inv = 0, n_logs = 0; long long seq = 0; while (p < end) {
        while (p < end && ((uint8_t)*p <= ' ' || *p == ',')) p++; if (p >= end) { Py_DECREF(sig_o); sink_abort(&sink); Py_RETURN_NONE; } if (*p == ']') break;
        if (*p != '"') { Py_DECREF(sig_o); sink_abort(&sink); Py_RETURN_NONE; } const char *ls = ++p; int has_esc = 0;
        while (p < end && *p != '"') { if (*p == '\\') { has_esc = 1; p++; if (p >= end) break; } p++; }
        if (p >= end) { Py_DECREF(sig_o); sink_abort(&sink); Py_RETURN_NONE; }
        if (!has_esc) process_raw_log_slice(ls, p - ls, PUMP_PID, (Py_ssize_t)strlen(PUMP_PID), 0, stack_ptr, stack_len, &sp, &saw_inv, slot, 0, sig_o, 5000, &seq, src_o, &sink);
        n_logs++; p++; } PyObject *evs = sink_finish(&sink); if (!evs) { Py_DECREF(sig_o); return NULL; }
    RawEnvObj *env = alloc_raw_env(); if (!env) { Py_DECREF(sig_o); Py_DECREF(evs); return NULL; }
    env->slot = slot; env->recv_mono = now_mono_sec(); env->_logs_off = logs_off; env->_n_logs = n_logs;
    Py_SETREF(env->signature, sig_o); Py_SETREF(env->source, Py_NewRef(src_o)); Py_SETREF(env->_predecoded, evs); Py_SETREF(env->_raw_msg, Py_NewRef(arg));
    return (PyObject *)env; }
typedef struct { PyObject_HEAD vectorcallfunc vectorcall; PyObject *dedup_d, *dedup_q, *dedup_app, *dedup_pop, *src_stats_d, *slow_fn, *empty_list;
    CircuitBreakerObj *cb; Py_ssize_t dedup_cap; double stall_gap_sec, last_any_msg; long long seq, decoded_events, duplicate_txs; char has_msg, custom_clock;
} StreamIngestorObj;
static PyObject *StreamIngestor_vectorcall(PyObject *callable, PyObject *const *args, size_t nargsf, PyObject *kwnames) {
    StreamIngestorObj *s = (StreamIngestorObj *)callable;
    if (PyVectorcall_NARGS(nargsf) != 1 || kwnames || !PyObject_TypeCheck(args[0], &RawEnvType)) return PyObject_Vectorcall(s->slow_fn, args, nargsf, kwnames);
    RawEnvObj *env = (RawEnvObj *)args[0]; if (env->fee_lamports != Py_None || env->_predecoded == Py_None
        || (env->pre_token_balances != Py_None && PyList_GET_SIZE(env->pre_token_balances) > 0)
        || (env->post_token_balances != Py_None && PyList_GET_SIZE(env->post_token_balances) > 0))
        return PyObject_Vectorcall(s->slow_fn, args, nargsf, kwnames); double now = env->recv_mono > 0.0 ? env->recv_mono : now_mono_sec();
    if (s->custom_clock || (s->has_msg && (now - s->last_any_msg) > s->stall_gap_sec))
        return PyObject_Vectorcall(s->slow_fn, args, nargsf, kwnames);
    s->has_msg = 1; s->last_any_msg = now; s->cb->_last_heartbeat_ms = now * 1000.0; s->cb->connected = 1;
    if (PyUnicode_GET_LENGTH(env->signature) > 0) { if (PyDict_GetItem(s->dedup_d, env->signature) != NULL) { s->duplicate_txs++; return Py_NewRef(s->empty_list); }
        PyDict_SetItem(s->dedup_d, env->signature, Py_False); PyObject *app = PyObject_CallOneArg(s->dedup_app, env->signature); Py_XDECREF(app);
        if (PyObject_Length(s->dedup_q) > s->dedup_cap) { PyObject *old = PyObject_CallNoArgs(s->dedup_pop);
            if (old) { PyDict_DelItem(s->dedup_d, old); PyErr_Clear(); Py_DECREF(old); } } } PyObject *st_o = PyDict_GetItem(s->src_stats_d, env->source);
    if (st_o) { PyObject **dp = _PyObject_GetDictPtr(st_o); if (dp && *dp) { PyObject *fa = PyDict_GetItem(*dp, g_fa_str);
            if (fa) { PyObject *nfa = PyLong_FromLongLong(PyLong_AS_LONG(fa) + 1); PyDict_SetItem(*dp, g_fa_str, nfa); Py_DECREF(nfa); } } }
    PyObject *evs = env->_predecoded; Py_ssize_t ne = PyList_GET_SIZE(evs); long long btime = env->block_time; for (Py_ssize_t i = 0; i < ne; i++) {
        ChainEventObj *e = (ChainEventObj *)PyList_GET_ITEM(evs, i);
        if (e->block_time <= 0) { if (btime <= 0) btime = (long long)time(NULL); e->block_time = btime; } e->seq_order += s->seq; }
    s->seq += (env->_n_logs > 0 ? env->_n_logs : (env->_logs != Py_None ? PyList_GET_SIZE(env->_logs) : 0)) + 1; s->decoded_events += ne; return Py_NewRef(evs); }
static int StreamIngestor_init(StreamIngestorObj *s, PyObject *args, PyObject *kwds) { PyObject *dd, *dq, *sd, *cb, *sf; Py_ssize_t cap; double stall; int cclk = 0;
    if (!PyArg_ParseTuple(args, "OOOOOndp", &dd, &dq, &sd, &cb, &sf, &cap, &stall, &cclk) || !PyObject_TypeCheck(cb, &CircuitBreakerType)) return -1;
    Py_XSETREF(s->dedup_d, Py_NewRef(dd)); Py_XSETREF(s->dedup_q, Py_NewRef(dq)); Py_XSETREF(s->src_stats_d, Py_NewRef(sd));
    Py_XSETREF(s->dedup_app, PyObject_GetAttrString(dq, "append")); Py_XSETREF(s->dedup_pop, PyObject_GetAttrString(dq, "popleft"));
    Py_XDECREF(s->cb); s->cb = (CircuitBreakerObj *)Py_NewRef(cb); Py_XSETREF(s->slow_fn, Py_NewRef(sf)); Py_XSETREF(s->empty_list, PyList_New(0));
    s->dedup_cap = cap; s->stall_gap_sec = stall; s->last_any_msg = now_mono_sec(); s->custom_clock = (char)cclk;
    s->vectorcall = StreamIngestor_vectorcall; return 0; } static void StreamIngestor_dealloc(StreamIngestorObj *s) {
    Py_XDECREF(s->dedup_d); Py_XDECREF(s->dedup_q); Py_XDECREF(s->dedup_app); Py_XDECREF(s->dedup_pop);
    Py_XDECREF(s->src_stats_d); Py_XDECREF(s->cb); Py_XDECREF(s->slow_fn); Py_XDECREF(s->empty_list); Py_TYPE(s)->tp_free((PyObject *)s); }
static PyMemberDef StreamIngestor_members[] = { M_DBL(StreamIngestorObj,last_any_msg), M_DBL(StreamIngestorObj,stall_gap_sec), M_LL(StreamIngestorObj,seq),
    M_LL(StreamIngestorObj,decoded_events), M_LL(StreamIngestorObj,duplicate_txs), M_BL(StreamIngestorObj,has_msg), M_BL(StreamIngestorObj,custom_clock), {NULL} };
static PyTypeObject StreamIngestorType = { PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.StreamIngestor", .tp_basicsize = sizeof(StreamIngestorObj),
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_VECTORCALL, .tp_new = PyType_GenericNew, .tp_init = (initproc)StreamIngestor_init,
    .tp_dealloc = (destructor)StreamIngestor_dealloc, .tp_call = PyVectorcall_Call, .tp_vectorcall_offset = offsetof(StreamIngestorObj, vectorcall),
    .tp_members = StreamIngestor_members, };
typedef struct { long long ts, slot; PyObject *wallet; long long lamports; double tokens_ui; uint8_t kind, is_mev; } Win10Item; typedef struct { PyObject_HEAD
    PyObject *mint, *_cfg, *_rep, *self_wallet, *dev_wallet, *_r_seed, *_r_roll, *_r_cabal, *_r_rug, *_r_syn;
    PyObject *s01_holdings, *wallet_cum_bought_tokens, *wallet_cum_sold_tokens, *wallet_cum_buy_sol, *wallet_net_tokens, *_wallet_spl_out;
    PyObject *organic_buyers_seen, *bottom30_holdings, *seen_burner_match, *seen_mm_whitelist_syndicate, *triggered_structures;
    PyObject *_all_traders, *_bundler_bridge_candidates, *_spl_bridge_candidates, *_sync_gas_buckets;
    PyObject *token_program, *creator, *token_name, *token_symbol, *_u10_counts, *behavioral_mev_wallets, *_genesis_cobuy_wallets;
    long long dev_prior_launches, genesis_slot, genesis_ts, last_event_slot, last_event_ts, valid_swap_count;
    long long peak_ts, prior_peak_gap_sec, _last_consol_break_ts, _last_consol_dur_sec, spl_transfer_count;
    long long organic_buy_tx_count, u10s_buyers, cur_slot, _streak_pos_slots, consec_inflow_slots, entry_count;
    long long last_v_sol_lamports, last_v_tok_raw, fee_bps_total, _buy10s_lam, _sell10s_lam;
    double minted_supply_ui, cum_net_sol, curve_pct, last_price_sol_per_m, cum_vwap_sol, cum_vwap_tokens_m, live_vwap_sol_per_m, peak_curve_pct;
    double outer_open_price_sol_per_m, outer_last_price_sol_per_m, outer_peak_price_sol_per_m;
    double s01_init_tokens, s01_sold_tokens, insider_buy_sol, insider_sell_sol, net10s_sol, buy10s_sol, sell10s_sol, cur_slot_buy_sol, cur_slot_sell_sol;
    double bottom30_init_tokens, bottom30_sold_tokens, cum_total_sol, cum_buy_sol, cum_wash_sol, cum_mev_sol, cum_cabal_buy_sol, cabal_net_tokens, live_purity_score;
    Win10Item *win_buf; uint32_t win_head, win_tail, win_cap, _eng_telem_mask;
    char _dev_registered, has_genesis_mint, is_graduated, is_outer_pool, _opening_offset_applied;
    char s01_first_sell_fired, zero_buy_dump_seen, seen_burner_empire_bridge, seen_serial_rugger, entry_triggered, is_cashback, is_mayhem, data_gap, _eng_block_logged;
} TokenStateObj;
typedef struct { PyObject *cfg_ptr, *mig_auth_set, *ign_rcv_set, *def_gas_set, *mev_prefixes;
    double std_supply, v_sol_init, v_tok_init_m, r_curve_init, grad_sol, fee_rate, min_p_sol, min_p_tok, inner_min_p, inner_max_p, max_swap_sol, jump_lim, mig_min_tok, spl_min_tok;
    double l1b_min_sol, l2_mult, l2_tok, l2_min_sol, l3_curve, l3_min_sol, s01_min_sol, s01_sell_sol, l4_min_sup, l4_min_off, l4_max_off;
    double s1_cmin, s1_cmax, s1_disp, s1_smin, s1_smax, s1_hc, s1_hcsmax, s1_a_off, s1_b_off, s1_b_unex, s1_net10, s1_bsr;
    double s2_cmin, s2_cmax, s2_zcp, s2_disp, s2_unex, s2_hc, s2_hc_unex, s2_lc, s2_lc_net, s2_net10, s2_bsr, s2_peak_r, s2b_vwap_r, s2b_net10;
    double s3_cmin, s3_cmax, s3_disp, s3_unex, s3_pur, s3_net10, s3_peak_r, gw_cmin, gw_cmax, mev_rt_ratio, m1_cb_curve, m1_cb_sol;
    long long l1_max, l1b_max_slot, l3_max_slot, s01_max_slot, pub_bot_min, m5_max_96h, m1_min_gas, s2b_min_gap, max_entries, mev_rt_slots, m1_cb_slot;
    long long s1_swaps, s1_wa_min, s1_wa_max, s1_min_w, s1_consec, s1_u10, s2_swaps, s2_zsec, s2_org, s2_u10, s2b_smax, s2b_u10, s3_swaps, s3_max_el, s3_u10;
    int reject_mayhem, s1_en, s1_vwap, s2_en, s2_vwap, s2b_en, s2b_zero_ins, s3_en, s3_vwap, gw_en, m1_cb_en; } CfgCache;
static CfgCache g_cc = {0}; typedef struct { uint8_t sec, kind; uint16_t off; const char *attr; } CfgFieldDesc;
#define CFD(s, k, f, a) {s, k, (uint16_t)offsetof(CfgCache, f), a}
static const CfgFieldDesc CFG_FIELDS[] = {
    CFD(0,0,std_supply,"standard_mint_supply_ui"), CFD(0,0,v_sol_init,"virtual_sol_init"), CFD(0,0,v_tok_init_m,"virtual_tokens_init_m"),
    CFD(0,0,r_curve_init,"real_curve_tokens_init_ui"), CFD(0,0,grad_sol,"graduation_sol_benchmark"), CFD(0,0,fee_rate,"swap_fee_rate"),
    CFD(0,0,min_p_sol,"min_price_update_sol"), CFD(0,0,min_p_tok,"min_price_update_tokens_ui"), CFD(0,0,inner_min_p,"inner_min_price_sol_per_m"),
    CFD(0,0,inner_max_p,"inner_max_price_sol_per_m"), CFD(0,0,max_swap_sol,"max_single_swap_sol"), CFD(0,0,jump_lim,"max_inner_single_tick_jump_ratio"),
    CFD(0,0,mig_min_tok,"migration_min_tokens_ui"), CFD(0,0,spl_min_tok,"spl_stealth_transfer_min_tokens_ui"), CFD(0,2,reject_mayhem,"reject_mayhem_coins"),
    CFD(0,1,mev_rt_slots,"mev_roundtrip_max_slots"), CFD(0,0,mev_rt_ratio,"mev_roundtrip_min_sell_ratio"),
    CFD(1,1,l1_max,"l1_max_prior_launches"), CFD(1,1,l1b_max_slot,"l1b_max_slot_offset"), CFD(1,0,l1b_min_sol,"l1b_min_buy_sol"),
    CFD(1,0,l2_mult,"l2_zero_buy_overage_mult"), CFD(1,0,l2_tok,"l2_zero_buy_overage_tokens_ui"), CFD(1,0,l2_min_sol,"l2_zero_buy_min_sell_sol"),
    CFD(1,1,l3_max_slot,"l3_max_slot_offset"), CFD(1,0,l3_curve,"l3_max_early_curve_pct"), CFD(1,0,l3_min_sol,"l3_min_buy_sol"),
    CFD(1,1,s01_max_slot,"s01_max_slot_offset"), CFD(1,0,s01_min_sol,"s01_min_insider_buy_sol"), CFD(1,0,s01_sell_sol,"s01_first_sell_min_sol"),
    CFD(1,0,l4_min_sup,"l4_min_bundle_supply_pct"), CFD(1,0,l4_min_off,"l4_bleed_offload_min"), CFD(1,0,l4_max_off,"l4_bleed_offload_max"),
    CFD(2,1,pub_bot_min,"global_public_bot_min_tokens"), CFD(2,1,max_entries,"max_entries_per_mint"),
    CFD(2,2,gw_en,"grad_watch_enabled"), CFD(2,0,gw_cmin,"grad_watch_curve_min"), CFD(2,0,gw_cmax,"grad_watch_curve_max"),
    CFD(3,2,s1_en,"enabled"), CFD(3,1,s1_swaps,"min_valid_swaps"), CFD(3,0,s1_cmin,"curve_pct_min"), CFD(3,0,s1_cmax,"curve_pct_max"),
    CFD(3,0,s1_disp,"min_buyer_dispersion"), CFD(3,2,s1_vwap,"require_above_vwap"), CFD(3,1,s1_wa_min,"branch_a_wait_sec_min"), CFD(3,1,s1_wa_max,"branch_a_wait_sec_max"),
    CFD(3,1,s1_min_w,"branch_a_min_s01_wallets"), CFD(3,0,s1_smin,"branch_a_supply_pct_min"), CFD(3,0,s1_smax,"branch_a_supply_pct_max"),
    CFD(3,0,s1_hc,"branch_a_high_curve_pct"), CFD(3,0,s1_hcsmax,"branch_a_high_curve_max_supply_pct"), CFD(3,0,s1_a_off,"branch_a_max_offload_ratio"),
    CFD(3,0,s1_b_off,"branch_b_min_offload_ratio"), CFD(3,0,s1_b_unex,"branch_b_max_unexited_pct"), CFD(3,1,s1_consec,"branch_b_min_consec_inflow_slots"),
    CFD(3,1,s1_u10,"min_u10s_buyers"), CFD(3,0,s1_net10,"min_net10s_sol"), CFD(3,0,s1_bsr,"min_buy_sell_ratio_10s"),
    CFD(4,2,s2_en,"enabled"), CFD(4,1,s2_swaps,"min_valid_swaps"), CFD(4,0,s2_cmin,"curve_pct_min"), CFD(4,0,s2_cmax,"curve_pct_max"),
    CFD(4,1,s2_zsec,"zombie_max_elapsed_sec"), CFD(4,0,s2_zcp,"zombie_min_curve_pct"), CFD(4,0,s2_disp,"min_buyer_dispersion"),
    CFD(4,1,s2_org,"min_organic_buyers"), CFD(4,0,s2_unex,"max_s01_unexited_pct"), CFD(4,0,s2_hc,"high_curve_pct"),
    CFD(4,0,s2_hc_unex,"high_curve_max_s01_unexited_pct"), CFD(4,0,s2_lc,"low_curve_pct"), CFD(4,0,s2_lc_net,"low_curve_min_net10s_sol"),
    CFD(4,1,s2_u10,"min_u10s_buyers"), CFD(4,0,s2_net10,"min_net10s_sol"), CFD(4,0,s2_bsr,"min_buy_sell_ratio_10s"),
    CFD(4,2,s2_vwap,"require_above_vwap"), CFD(4,0,s2_peak_r,"near_peak_curve_ratio"), CFD(4,2,s2b_en,"branch_b_enabled"),
    CFD(4,0,s2b_vwap_r,"branch_b_min_vwap_ratio"), CFD(4,1,s2b_min_gap,"branch_b_min_sec_since_peak"), CFD(4,1,s2b_smax,"branch_b_max_sec_since_peak"),
    CFD(4,1,s2b_u10,"branch_b_min_u10s_buyers"), CFD(4,0,s2b_net10,"branch_b_min_net10s_sol"), CFD(4,2,s2b_zero_ins,"branch_b_require_zero_insider_sell"),
    CFD(5,2,s3_en,"enabled"), CFD(5,1,s3_swaps,"min_valid_swaps"), CFD(5,0,s3_cmin,"curve_pct_min"), CFD(5,0,s3_cmax,"curve_pct_max"),
    CFD(5,1,s3_max_el,"max_elapsed_sec"), CFD(5,0,s3_disp,"min_buyer_dispersion"), CFD(5,0,s3_unex,"max_s01_unexited_pct"),
    CFD(5,0,s3_pur,"min_live_purity_score"), CFD(5,1,s3_u10,"min_u10s_buyers"), CFD(5,0,s3_net10,"min_net10s_sol"),
    CFD(5,2,s3_vwap,"require_above_vwap"), CFD(5,0,s3_peak_r,"near_peak_curve_ratio"),
    CFD(6,1,m5_max_96h,"max_public_bot_tokens_96h"), CFD(7,1,m1_min_gas,"min_gas_lamports"),
    CFD(7,2,m1_cb_en,"cobuy_enabled"), CFD(7,1,m1_cb_slot,"max_cobuy_slot_offset"), CFD(7,0,m1_cb_curve,"max_cobuy_curve_pct"), CFD(7,0,m1_cb_sol,"min_cobuy_sol"), };
static const CfgCache *get_cfg_cache(PyObject *cfg) { if (g_cc.cfg_ptr == cfg) return &g_cc;
    const char *sn[9] = {"protocol","gates","runtime","s1","s2","s3","master5_graph","master1_graph","denylist"}; PyObject *so[9] = {0};
    for (int i = 0; i < 9; i++) { so[i] = PyObject_GetAttrString(cfg, sn[i]); if (!so[i]) { for (int j = 0; j < i; j++) Py_DECREF(so[j]); return NULL; } }
    for (size_t i = 0; i < sizeof(CFG_FIELDS)/sizeof(CFG_FIELDS[0]); i++) { PyObject *v = PyObject_GetAttrString(so[CFG_FIELDS[i].sec], CFG_FIELDS[i].attr);
        char *dst = (char *)&g_cc + CFG_FIELDS[i].off; if (CFG_FIELDS[i].kind == 0) *(double *)dst = v ? PyFloat_AsDouble(v) : 0.0;
        else if (CFG_FIELDS[i].kind == 1) *(long long *)dst = v ? PyLong_AsLongLong(v) : 0; else *(int *)dst = v ? (PyObject_IsTrue(v) > 0) : 0; Py_XDECREF(v); }
    Py_XSETREF(g_cc.mig_auth_set, PyObject_GetAttrString(so[8],"known_migration_authorities"));
    Py_XSETREF(g_cc.ign_rcv_set, PyObject_GetAttrString(so[8],"ignored_burn_and_fee_receivers"));
    Py_XSETREF(g_cc.def_gas_set, PyObject_GetAttrString(so[8],"default_terminal_gas_lamports"));
    Py_XSETREF(g_cc.mev_prefixes, PyObject_GetAttrString(so[8],"vanity_mev_prefixes")); Py_XSETREF(g_cc.cfg_ptr, Py_NewRef(cfg));
    for (int i = 0; i < 9; i++) Py_DECREF(so[i]); return &g_cc; }
static inline int is_nonempty_str(PyObject *s) { return s && PyUnicode_Check(s) && PyUnicode_GET_LENGTH(s) > 0; }
static inline int str_eq_lit(PyObject *s, const char *lit) { Py_ssize_t n = (Py_ssize_t)strlen(lit), sl = 0;
    if (!s || !PyUnicode_Check(s) || PyUnicode_GET_LENGTH(s) != n) return 0; const char *p = PyUnicode_AsUTF8AndSize(s, &sl);
    return p && sl == n && memcmp(p, lit, n) == 0; }
static inline int str_eq_obj(PyObject *a, PyObject *b) { return (a == b) ? 1 : (PyObject_RichCompareBool(a, b, Py_EQ) > 0); }
static inline int is_sol_quote_str(PyObject *q) { return q == g_empty_str || q == g_zero_pk || !is_nonempty_str(q) || str_eq_lit(q, ZERO_PK) || str_eq_lit(q, WSOL_PK); }
static inline int fast_is_mev(const CfgCache *cc, PyObject *addr) {
    if (!is_nonempty_str(addr) || !cc->mev_prefixes || !PyTuple_CheckExact(cc->mev_prefixes)) return 0;
    Py_ssize_t alen; const char *as = PyUnicode_AsUTF8AndSize(addr, &alen); if (!as) return 0;
    for (Py_ssize_t i = 0, n = PyTuple_GET_SIZE(cc->mev_prefixes); i < n; i++) {
        Py_ssize_t pl; const char *ps = PyUnicode_AsUTF8AndSize(PyTuple_GET_ITEM(cc->mev_prefixes, i), &pl);
        if (ps && pl <= alen && memcmp(as, ps, pl) == 0) return 1; } return 0; }
static inline double dict_get_dbl(PyObject *d, PyObject *k) { PyObject *v = PyDict_GetItem(d, k); return v ? PyFloat_AS_DOUBLE(v) : 0.0; }
static inline void dict_set_dbl(PyObject *d, PyObject *k, double val) { PyObject *v = PyFloat_FromDouble(val); if (v) { PyDict_SetItem(d, k, v); Py_DECREF(v); } }
static inline double clamp_d(double v, double lo, double hi) { return v < lo ? lo : (v > hi ? hi : v); }
static inline int rep_is_pub_bot(TokenStateObj *st, const CfgCache *cc, PyObject *w) { if (!is_nonempty_str(w)) return 0;
    if (st->_r_seed && PySet_Contains(st->_r_seed, w) > 0) return 1; PyObject *tm = st->_r_roll ? PyDict_GetItem(st->_r_roll, w) : NULL;
    return tm && PyDict_CheckExact(tm) && PyDict_GET_SIZE(tm) >= cc->pub_bot_min; }
static inline long long rep_96h_cnt(TokenStateObj *st, const CfgCache *cc, PyObject *w) { PyObject *tm = st->_r_roll ? PyDict_GetItem(st->_r_roll, w) : NULL;
    long long c = (tm && PyDict_CheckExact(tm)) ? PyDict_GET_SIZE(tm) : 0;
    return (st->_r_seed && PySet_Contains(st->_r_seed, w) > 0 && cc->pub_bot_min > c) ? cc->pub_bot_min : c; }
static void check_syndicate_c(TokenStateObj *st, const CfgCache *cc, PyObject *w) { if (!is_nonempty_str(w) || !st->_r_syn || rep_is_pub_bot(st, cc, w)) return;
    PyObject *m = PyDict_GetItem(st->_r_syn, w); if (!m) return; PyObject *tag = PyObject_GetAttrString(m, "tag"); if (!tag) { PyErr_Clear(); return; }
    if (str_eq_lit(tag, "BLACKLIST_BURNER_RUG_EMPIRE")) { st->seen_burner_empire_bridge = 1;
        if (st->seen_burner_match == Py_None) Py_SETREF(st->seen_burner_match, Py_NewRef(m));
    } else if (str_eq_lit(tag, "CONDITIONAL_WHITELIST_MM_SYNDICATE") && st->seen_mm_whitelist_syndicate == Py_None) {
        Py_SETREF(st->seen_mm_whitelist_syndicate, Py_NewRef(m)); } Py_DECREF(tag); }
static void scrub_behavioral_mev_c(TokenStateObj *st, PyObject *wallet) {
    double scrubbed_bsol = 0.0, scrubbed_msol = 0.0; long long scrubbed_btxs = 0; int bought_slot0 = 0;
    for (uint32_t wi = st->win_head; wi != st->win_tail; wi = (wi + 1) & (st->win_cap - 1)) {
        Win10Item *it = &st->win_buf[wi];
        if (!it->is_mev && str_eq_obj(it->wallet, wallet)) {
            if (st->genesis_slot > 0 && it->kind == 1 && it->slot == st->genesis_slot) bought_slot0 = 1;
            it->is_mev = 1; double isol = (double)it->lamports * 1e-9; scrubbed_msol += isol;
            if (it->kind == 1) {
                st->_buy10s_lam -= it->lamports; scrubbed_bsol += isol; scrubbed_btxs++;
                if (is_nonempty_str(wallet)) {
                    PyObject *cur = PyDict_GetItem(st->_u10_counts, wallet); long cnt = cur ? PyLong_AS_LONG(cur) : 0;
                    if (cnt <= 1) { if (cur) { PyDict_DelItem(st->_u10_counts, wallet); st->u10s_buyers--; } }
                    else { PyObject *nv = PyLong_FromLong(cnt - 1); PyDict_SetItem(st->_u10_counts, wallet, nv); Py_DECREF(nv); }
                }
            } else if (it->kind == 2) st->_sell10s_lam -= it->lamports;
        }
    }
    st->cum_mev_sol += scrubbed_msol;
    if (scrubbed_btxs > 0) {
        st->organic_buy_tx_count = (st->organic_buy_tx_count > scrubbed_btxs) ? (st->organic_buy_tx_count - scrubbed_btxs) : 0;
        double rem_bsol = dict_get_dbl(st->wallet_cum_buy_sol, wallet) - scrubbed_bsol;
        if (rem_bsol <= 1e-6) {
            if (PyDict_Contains(st->wallet_cum_buy_sol, wallet) > 0) PyDict_DelItem(st->wallet_cum_buy_sol, wallet);
            PySet_Discard(st->organic_buyers_seen, wallet);
        } else dict_set_dbl(st->wallet_cum_buy_sol, wallet, rem_bsol);
    }
    if (!bought_slot0) { PySet_Discard(st->_bundler_bridge_candidates, wallet); PySet_Discard(st->_genesis_cobuy_wallets, wallet); }
}
static void win10_push(TokenStateObj *st, long long ts, long long slot, PyObject *wallet, long long lam, double tok_ui, uint8_t kind, uint8_t is_mev) {
    uint32_t next = (st->win_tail + 1) & (st->win_cap - 1); if (next == st->win_head) { uint32_t ncap = st->win_cap * 2, j = 0;
        Win10Item *nb = (Win10Item *)PyMem_Malloc(sizeof(Win10Item) * ncap); if (!nb) return;
        for (uint32_t i = st->win_head; i != st->win_tail; i = (i + 1) & (st->win_cap - 1)) nb[j++] = st->win_buf[i];
        PyMem_Free(st->win_buf); st->win_buf = nb; st->win_head = 0; st->win_tail = j; st->win_cap = ncap; next = j + 1; }
    st->win_buf[st->win_tail] = (Win10Item){ts, slot, Py_NewRef(wallet), lam, tok_ui, kind, is_mev}; st->win_tail = next; if (!is_mev) { if (kind == 1) { st->_buy10s_lam += lam;
            if (is_nonempty_str(wallet)) { PyObject *cur = PyDict_GetItem(st->_u10_counts, wallet); long cnt = cur ? PyLong_AS_LONG(cur) : 0;
                if (cnt == 0) st->u10s_buyers++; PyObject *nv = PyLong_FromLong(cnt + 1); PyDict_SetItem(st->_u10_counts, wallet, nv); Py_DECREF(nv); }
        } else if (kind == 2) st->_sell10s_lam += lam; } while (st->win_head != st->win_tail && (ts - st->win_buf[st->win_head].ts) > 10) {
        Win10Item *old = &st->win_buf[st->win_head]; if (!old->is_mev) { if (old->kind == 1) { st->_buy10s_lam -= old->lamports; if (is_nonempty_str(old->wallet)) {
                    PyObject *cur = PyDict_GetItem(st->_u10_counts, old->wallet); long cnt = cur ? PyLong_AS_LONG(cur) : 0;
                    if (cnt <= 1) { if (cur) { PyDict_DelItem(st->_u10_counts, old->wallet); st->u10s_buyers--; } }
                    else { PyObject *nv = PyLong_FromLong(cnt - 1); PyDict_SetItem(st->_u10_counts, old->wallet, nv); Py_DECREF(nv); } }
            } else if (old->kind == 2) st->_sell10s_lam -= old->lamports; } Py_DECREF(old->wallet); st->win_head = (st->win_head + 1) & (st->win_cap - 1); }
    st->buy10s_sol = (double)st->_buy10s_lam * 1e-9; st->sell10s_sol = (double)st->_sell10s_lam * 1e-9; st->net10s_sol = (double)(st->_buy10s_lam - st->_sell10s_lam) * 1e-9;
}
typedef struct { char valid_inner, outer_swap, mig, ins_sell, zb_dump; } RawTickFlags;
static RawTickFlags apply_event_c(TokenStateObj *st, ChainEventObj *ev, const CfgCache *cc) { RawTickFlags fl = {0,0,0,0,0};
    if (st->genesis_slot == 0 && ev->slot > 0) st->genesis_slot = ev->slot;
    else if (ev->slot > 0 && ev->slot < st->genesis_slot && st->valid_swap_count == 0) st->genesis_slot = ev->slot;
    if (st->genesis_ts == 0 && ev->block_time > 0) st->genesis_ts = ev->block_time;
    else if (ev->block_time > 0 && ev->block_time < st->genesis_ts && st->valid_swap_count == 0) st->genesis_ts = ev->block_time;
    if (ev->slot > st->last_event_slot) st->last_event_slot = ev->slot; if (ev->block_time > st->last_event_ts) st->last_event_ts = ev->block_time;
    if (ev->virtual_sol_reserves_lamports > 0 && ev->virtual_token_reserves_raw > 0) { st->last_v_sol_lamports = ev->virtual_sol_reserves_lamports; st->last_v_tok_raw = ev->virtual_token_reserves_raw; }
    if (is_nonempty_str(ev->token_program)) Py_SETREF(st->token_program, Py_NewRef(ev->token_program));
    if (is_nonempty_str(ev->creator)) Py_SETREF(st->creator, Py_NewRef(ev->creator)); if (ev->fee_bps_total > 0) st->fee_bps_total = ev->fee_bps_total;
    if (ev->is_cashback) st->is_cashback = 1; if (ev->is_mayhem) st->is_mayhem = 1;
    if (is_nonempty_str(ev->token_name) && !is_nonempty_str(st->token_name)) Py_SETREF(st->token_name, Py_NewRef(ev->token_name));
    if (is_nonempty_str(ev->token_symbol) && !is_nonempty_str(st->token_symbol)) Py_SETREF(st->token_symbol, Py_NewRef(ev->token_symbol));
    int kind = ev->kind; if (kind == 8) { if (!st->has_genesis_mint) { st->has_genesis_mint = 1;
            if (ev->token_amount_ui > st->minted_supply_ui) st->minted_supply_ui = ev->token_amount_ui;
            PyObject *dev = (is_nonempty_str(ev->ori_sender) && !str_eq_lit(ev->ori_sender, "0x0")) ? ev->ori_sender : ev->trader_wallet;
            if (is_nonempty_str(dev) && !str_eq_lit(dev, "UNKNOWN_DEV")) { Py_SETREF(st->dev_wallet, Py_NewRef(dev)); if (!st->_dev_registered) {
                    PyObject *pr = PyObject_CallMethod(st->_rep, "register_new_genesis_dev", "O", dev);
                    if (pr) { st->dev_prior_launches = PyLong_AsLongLong(pr); Py_DECREF(pr); } else PyErr_Clear(); st->_dev_registered = 1; }
                check_syndicate_c(st, cc, dev); if (!rep_is_pub_bot(st, cc, dev) && st->_r_rug && PySet_Contains(st->_r_rug, dev) > 0) st->seen_serial_rugger = 1; }
        } return fl; } if (kind == 9) { if (!isnan(ev->real_token_reserves_ui) && !st->is_outer_pool) {
            st->curve_pct = clamp_d((1.0 - ev->real_token_reserves_ui / cc->r_curve_init) * 100.0, 0.0, 100.0);
            if (st->curve_pct >= st->peak_curve_pct) { st->peak_curve_pct = st->curve_pct; st->peak_ts = ev->block_time; } } return fl; } if (kind == 3) {
        PyObject *sender = (is_nonempty_str(ev->ori_sender) && !str_eq_lit(ev->ori_sender, "0x0")) ? ev->ori_sender : ev->trader_wallet, *rcv = ev->receiver;
        double mig_fl = (st->minted_supply_ui > 0.0 && 0.08 * st->minted_supply_ui > cc->mig_min_tok) ? 0.08 * st->minted_supply_ui : cc->mig_min_tok;
        int rcv_ign = PySet_Contains(cc->ign_rcv_set, rcv) > 0;
        int is_mig = (PySet_Contains(cc->mig_auth_set, sender) > 0) || (PySet_Contains(cc->mig_auth_set, ev->trader_wallet) > 0)
                  || (!rcv_ign && ev->token_amount_ui >= mig_fl && !str_eq_obj(ev->caller, sender))
                  || (!rcv_ign && ev->token_amount_ui >= cc->mig_min_tok && (st->curve_pct >= 80.0 || ev->is_outer_pool_hint))
                  || (!rcv_ign && ev->sol_amount == 0.0 && (str_eq_lit(ev->caller, "0x0") || str_eq_lit(ev->caller, "BONDING_CURVE_PDA") || str_eq_lit(ev->caller, "MIGRATION_PDA")));
        if (is_mig) { if (!st->is_graduated) { st->is_graduated = 1; fl.mig = 1; } st->is_outer_pool = 1; st->curve_pct = 100.0; return fl; }
        if (!st->is_outer_pool && !ev->is_outer_pool_hint && !rcv_ign && ev->token_amount_ui > 0.0) {
            if (is_nonempty_str(st->self_wallet) && (str_eq_obj(sender, st->self_wallet) || str_eq_obj(rcv, st->self_wallet))) return fl;
            if (is_nonempty_str(sender) && !str_eq_lit(sender, "0x0")) { if (PyDict_Contains(st->wallet_net_tokens, sender) > 0) {
                    double rem = dict_get_dbl(st->wallet_net_tokens, sender) - ev->token_amount_ui;
                    dict_set_dbl(st->wallet_net_tokens, sender, rem > 0.0 ? rem : 0.0);
                    if (is_nonempty_str(rcv) && !str_eq_lit(rcv, "0x0")) dict_set_dbl(st->wallet_net_tokens, rcv, dict_get_dbl(st->wallet_net_tokens, rcv) + ev->token_amount_ui);
                } double prev_s = dict_get_dbl(st->_wallet_spl_out, sender), cur_s = prev_s + ev->token_amount_ui; dict_set_dbl(st->_wallet_spl_out, sender, cur_s);
                if (!((ev->token_amount_ui >= cc->spl_min_tok) || (prev_s < cc->spl_min_tok && cur_s >= cc->spl_min_tok))) return fl;
            } else if (ev->token_amount_ui < cc->spl_min_tok) return fl; st->spl_transfer_count++;
            if (is_nonempty_str(sender) && !str_eq_lit(sender, "0x0")) check_syndicate_c(st, cc, sender); if (is_nonempty_str(rcv) && !str_eq_lit(rcv, "0x0")) {
                check_syndicate_c(st, cc, rcv); if ((str_eq_obj(sender, st->dev_wallet) || PyDict_Contains(st->s01_holdings, sender) > 0)
                    && !str_eq_obj(rcv, st->dev_wallet) && !fast_is_mev(cc, rcv) && PySet_Contains(st->behavioral_mev_wallets, rcv) == 0 && rep_96h_cnt(st, cc, rcv) <= cc->m5_max_96h)
                    PySet_Add(st->_spl_bridge_candidates, rcv); } } return fl; } if (kind != 1 && kind != 2) return fl;
    if (ev->is_outer_pool_hint) st->is_outer_pool = st->is_graduated = 1;
    PyObject *wallet = is_nonempty_str(ev->trader_wallet) ? ev->trader_wallet : (is_nonempty_str(ev->ori_sender) ? ev->ori_sender : ev->caller);
    if (st->is_outer_pool) {
        if (is_nonempty_str(wallet) && (!is_nonempty_str(st->self_wallet) || !str_eq_obj(wallet, st->self_wallet)) && ev->token_amount_ui > 0.0) {
            if (kind == 1) dict_set_dbl(st->wallet_net_tokens, wallet, dict_get_dbl(st->wallet_net_tokens, wallet) + ev->token_amount_ui); else {
                dict_set_dbl(st->wallet_cum_sold_tokens, wallet, dict_get_dbl(st->wallet_cum_sold_tokens, wallet) + ev->token_amount_ui);
                double rem = dict_get_dbl(st->wallet_net_tokens, wallet) - ev->token_amount_ui; dict_set_dbl(st->wallet_net_tokens, wallet, rem > 0.0 ? rem : 0.0); }
        } if (ev->sol_amount >= 0.01 && ev->token_amount_ui >= 500.0) { double p_out = ev->sol_amount / (ev->token_amount_ui * 1e-6);
            if (st->outer_open_price_sol_per_m <= 0.0) {
                st->outer_open_price_sol_per_m = st->outer_last_price_sol_per_m = st->outer_peak_price_sol_per_m = p_out; fl.outer_swap = 1; } else {
                double hi1 = st->outer_open_price_sol_per_m * 50.0, hi2 = st->outer_last_price_sol_per_m * 20.0;
                if (p_out >= st->outer_open_price_sol_per_m * 0.01 && p_out <= (hi1 > hi2 ? hi1 : hi2)) { st->outer_last_price_sol_per_m = p_out;
                    if (p_out > st->outer_peak_price_sol_per_m) st->outer_peak_price_sol_per_m = p_out; fl.outer_swap = 1; } } } return fl; }
    double sol = ev->sol_amount, tok = ev->token_amount_ui, tok_m = tok * 1e-6; int is_valid = (sol >= cc->min_p_sol && tok >= cc->min_p_tok);
    if (is_valid && st->last_price_sol_per_m > 0.0) { double rp = sol / tok_m;
        if (rp > st->last_price_sol_per_m * cc->jump_lim || rp < st->last_price_sol_per_m / cc->jump_lim) is_valid = 0; }
    if (ev->precomputed_is_valid_swap == 0) is_valid = 0; if (!st->_opening_offset_applied && !st->has_genesis_mint && is_valid) {
        double fp = (!isnan(ev->precomputed_price_sol_per_m) && ev->precomputed_price_sol_per_m > 0.0) ? ev->precomputed_price_sol_per_m : (sol / tok_m);
        if (fp > 0.02 && fp < 2.0) st->cum_net_sol = clamp_d(sqrt(cc->v_sol_init * cc->v_tok_init_m * fp) - cc->v_sol_init, 0.0, cc->grad_sol * 0.92);
        st->_opening_offset_applied = 1; } double vn = st->cum_net_sol + (kind == 1 ? sol * (1.0 - cc->fee_rate) : -sol / (1.0 - cc->fee_rate));
    st->cum_net_sol = vn > 0.0 ? vn : 0.0; if (!is_valid) return fl;
    st->last_price_sol_per_m = (!isnan(ev->precomputed_price_sol_per_m) && ev->precomputed_price_sol_per_m > 0.0) ? ev->precomputed_price_sol_per_m : (sol / tok_m);
    if (st->last_price_sol_per_m <= 0.0) return fl; fl.valid_inner = 1; st->valid_swap_count++;
    if (!isnan(ev->real_token_reserves_ui)) st->curve_pct = clamp_d((1.0 - ev->real_token_reserves_ui / cc->r_curve_init) * 100.0, 0.0, 100.0);
    else if (!isnan(ev->precomputed_curve_pct)) st->curve_pct = ev->precomputed_curve_pct;
    else st->curve_pct = clamp_d((st->cum_net_sol / cc->grad_sol) * 100.0, 0.0, 100.0);
    if (!isnan(ev->precomputed_vwap_sol_per_m) && ev->precomputed_vwap_sol_per_m > 0.0) { st->live_vwap_sol_per_m = ev->precomputed_vwap_sol_per_m;
        if (kind == 1) { st->cum_vwap_sol += sol; st->cum_vwap_tokens_m += tok_m; } } else { st->cum_vwap_sol += sol; st->cum_vwap_tokens_m += tok_m;
        st->live_vwap_sol_per_m = st->cum_vwap_tokens_m > 1e-9 ? (st->cum_vwap_sol / st->cum_vwap_tokens_m) : st->last_price_sol_per_m; }
    int has_w = is_nonempty_str(wallet); if (has_w && is_nonempty_str(st->self_wallet) && str_eq_obj(wallet, st->self_wallet)) { st->prior_peak_gap_sec = 0;
        if (st->curve_pct >= st->peak_curve_pct) { if (st->peak_ts > 0 && ev->block_time > st->peak_ts) st->prior_peak_gap_sec = ev->block_time - st->peak_ts;
            st->peak_curve_pct = st->curve_pct; st->peak_ts = ev->block_time; } return fl; }
    int is_mev = fast_is_mev(cc, wallet) || (ev->caller != wallet && fast_is_mev(cc, ev->caller)) || (has_w && PySet_Contains(st->behavioral_mev_wallets, wallet) > 0), is_pub = has_w ? rep_is_pub_bot(st, cc, wallet) : 0;
    long long s_off = (st->genesis_slot > 0 && ev->slot > st->genesis_slot) ? (ev->slot - st->genesis_slot) : 0; if (has_w) PySet_Add(st->_all_traders, wallet);
    if (kind == 2 && has_w && !is_mev && cc->mev_rt_slots >= 0 && !str_eq_obj(wallet, st->dev_wallet) && !str_eq_lit(wallet, "0x0")) {
        double rt_btok = 0.0, rt_stok = 0.0;
        for (uint32_t wi = st->win_head; wi != st->win_tail; wi = (wi + 1) & (st->win_cap - 1)) {
            Win10Item *it = &st->win_buf[wi];
            if (!it->is_mev && it->slot <= ev->slot && (ev->slot - it->slot) <= cc->mev_rt_slots && str_eq_obj(it->wallet, wallet)) {
                if (it->kind == 1) rt_btok += it->tokens_ui; else if (it->kind == 2) rt_stok += it->tokens_ui;
            }
        }
        if (rt_btok > 0.0 && (rt_stok + tok) >= rt_btok * cc->mev_rt_ratio) {
            is_mev = 1; PySet_Add(st->behavioral_mev_wallets, wallet); scrub_behavioral_mev_c(st, wallet);
        }
    }
    long long gas = ev->gas_lamports; if (has_w && !is_mev && !is_pub && gas > cc->m1_min_gas && (gas % 5000) != 0 && !str_eq_lit(wallet, "0x0")) {
        PyObject *gi = PyLong_FromLongLong(gas); if (gi && PySet_Contains(cc->def_gas_set, gi) == 0) { PyObject *key = Py_BuildValue("(LiO)", ev->slot, kind, gi);
            if (key) { PyObject *bs = PyDict_GetItem(st->_sync_gas_buckets, key);
                if (!bs) { bs = PySet_New(NULL); PyDict_SetItem(st->_sync_gas_buckets, key, bs); Py_DECREF(bs); } PySet_Add(bs, wallet); Py_DECREF(key); } }
        Py_XDECREF(gi); }
    if (kind == 1 && cc->m1_cb_en && st->has_genesis_mint && has_w && !is_mev && !is_pub && !str_eq_lit(wallet, "0x0") && s_off <= cc->m1_cb_slot && st->curve_pct <= cc->m1_cb_curve && sol >= cc->m1_cb_sol) {
        PySet_Add(st->_genesis_cobuy_wallets, wallet);
    }
    if (kind == 1 && has_w) { dict_set_dbl(st->wallet_cum_bought_tokens, wallet, dict_get_dbl(st->wallet_cum_bought_tokens, wallet) + tok);
        dict_set_dbl(st->wallet_net_tokens, wallet, dict_get_dbl(st->wallet_net_tokens, wallet) + tok);
        if (!is_mev) dict_set_dbl(st->wallet_cum_buy_sol, wallet, dict_get_dbl(st->wallet_cum_buy_sol, wallet) + sol); } else if (kind == 2 && has_w) {
        double sold_tot = dict_get_dbl(st->wallet_cum_sold_tokens, wallet) + tok, rem = dict_get_dbl(st->wallet_net_tokens, wallet) - tok;
        dict_set_dbl(st->wallet_cum_sold_tokens, wallet, sold_tot); dict_set_dbl(st->wallet_net_tokens, wallet, rem > 0.0 ? rem : 0.0);
        if (sold_tot > dict_get_dbl(st->wallet_cum_bought_tokens, wallet) * cc->l2_mult + cc->l2_tok && sol >= cc->l2_min_sol) {
            if (!st->zero_buy_dump_seen) fl.zb_dump = 1; st->zero_buy_dump_seen = 1;
            if (!st->s01_first_sell_fired) { st->s01_first_sell_fired = 1; fl.ins_sell = 1; }
            if (st->has_genesis_mint && !str_eq_obj(wallet, st->dev_wallet) && rep_96h_cnt(st, cc, wallet) <= cc->m5_max_96h) PySet_Add(st->_spl_bridge_candidates, wallet);
            check_syndicate_c(st, cc, wallet); } }
    if (kind == 1 && has_w && !is_mev && s_off <= cc->l1b_max_slot && sol >= cc->l1b_min_sol) check_syndicate_c(st, cc, wallet);
    if (kind == 1 && has_w && !is_pub && !st->seen_serial_rugger && (s_off <= cc->l3_max_slot || st->curve_pct < cc->l3_curve) && sol >= cc->l3_min_sol) {
        if (st->_r_rug && PySet_Contains(st->_r_rug, wallet) > 0) st->seen_serial_rugger = 1; }
    if (st->cur_slot == 0) st->cur_slot = ev->slot; else if (ev->slot > st->cur_slot) { double snet = st->cur_slot_buy_sol - st->cur_slot_sell_sol;
        if (snet > 0.0) st->_streak_pos_slots++; else if (snet < 0.0) st->_streak_pos_slots = 0;
        st->cum_wash_sol += 2.0 * (st->cur_slot_buy_sol < st->cur_slot_sell_sol ? st->cur_slot_buy_sol : st->cur_slot_sell_sol);
        st->cur_slot = ev->slot; st->cur_slot_buy_sol = st->cur_slot_sell_sol = 0.0; }
    int is_cabal = (has_w && st->_r_cabal && PySet_Contains(st->_r_cabal, wallet) > 0); if (kind == 1) { st->cur_slot_buy_sol += sol; st->cum_buy_sol += sol;
        if (is_cabal) { st->cum_cabal_buy_sol += sol; st->cabal_net_tokens += tok; }
        if (!is_mev && has_w) { PySet_Add(st->organic_buyers_seen, wallet); st->organic_buy_tx_count++; } } else { st->cur_slot_sell_sol += sol;
        if (is_cabal) { double c = st->cabal_net_tokens - tok; st->cabal_net_tokens = c > 0.0 ? c : 0.0; } }
    st->cum_total_sol += sol; if (is_mev) st->cum_mev_sol += sol;
    st->consec_inflow_slots = st->_streak_pos_slots + ((st->cur_slot_buy_sol > st->cur_slot_sell_sol) ? 1 : 0);
    int is_s01 = st->has_genesis_mint && has_w && (str_eq_obj(wallet, st->dev_wallet) || (s_off <= cc->s01_max_slot && !is_mev && !is_pub && sol >= cc->s01_min_sol));
    if (kind == 1 && is_s01 && s_off <= cc->s01_max_slot) { dict_set_dbl(st->s01_holdings, wallet, dict_get_dbl(st->s01_holdings, wallet) + tok);
        st->s01_init_tokens += tok; st->insider_buy_sol += sol;
        if (!str_eq_obj(wallet, st->dev_wallet) && sol >= cc->l1b_min_sol && rep_96h_cnt(st, cc, wallet) <= cc->m5_max_96h) PySet_Add(st->_bundler_bridge_candidates, wallet);
    } else if (kind == 2 && has_w && PyDict_Contains(st->s01_holdings, wallet) > 0) { double h = dict_get_dbl(st->s01_holdings, wallet); if (h > 0.0) {
            double sd = h < tok ? h : tok; dict_set_dbl(st->s01_holdings, wallet, h - sd); st->s01_sold_tokens += sd; st->insider_sell_sol += sol;
            if (!st->s01_first_sell_fired && sol >= cc->s01_sell_sol) { st->s01_first_sell_fired = 1; fl.ins_sell = 1; } } } st->prior_peak_gap_sec = 0;
    if (st->curve_pct >= st->peak_curve_pct) { if (st->peak_ts > 0) { long long gap = ev->block_time > st->peak_ts ? (ev->block_time - st->peak_ts) : 0;
            st->prior_peak_gap_sec = gap; if (gap >= cc->s2b_min_gap) { st->_last_consol_break_ts = ev->block_time; st->_last_consol_dur_sec = gap; } }
        st->peak_curve_pct = st->curve_pct; st->peak_ts = ev->block_time; } if (st->curve_pct < 30.0 && kind == 1 && !is_mev && has_w) {
        dict_set_dbl(st->bottom30_holdings, wallet, dict_get_dbl(st->bottom30_holdings, wallet) + tok); st->bottom30_init_tokens += tok;
    } else if (kind == 2 && has_w && PyDict_Contains(st->bottom30_holdings, wallet) > 0) { double bh = dict_get_dbl(st->bottom30_holdings, wallet);
        if (bh > 0.0) { double sb = bh < tok ? bh : tok; dict_set_dbl(st->bottom30_holdings, wallet, bh - sb); st->bottom30_sold_tokens += sb; } }
    win10_push(st, ev->block_time, ev->slot, wallet, (long long)llround(sol * 1e9), tok, (uint8_t)kind, (uint8_t)is_mev);
    double wcur = st->cum_wash_sol + 2.0 * (st->cur_slot_buy_sol < st->cur_slot_sell_sol ? st->cur_slot_buy_sol : st->cur_slot_sell_sol);
    double dtot = st->cum_total_sol > 1e-6 ? st->cum_total_sol : 1e-6, dbuy = st->cum_buy_sol > 1e-6 ? st->cum_buy_sol : 1e-6;
    double wr = clamp_d(wcur / dtot, 0.0, 1.0), cs = clamp_d(st->cum_cabal_buy_sol / dbuy, 0.0, 1.0), ms = clamp_d(st->cum_mev_sol / dtot, 0.0, 1.0);
    double disp = (double)PySet_GET_SIZE(st->organic_buyers_seen) / (double)(st->organic_buy_tx_count > 1 ? st->organic_buy_tx_count : 1);
    st->live_purity_score = clamp_d(100.0 * (1.0 - (0.40 * wr + 0.30 * cs + 0.20 * (1.0 - disp) + 0.10 * ms)), 0.0, 100.0); return fl; }
static PyObject *TokenStateBase_new(PyTypeObject *type, PyObject *args, PyObject *kwds) {
    TokenStateObj *s = (TokenStateObj *)type->tp_alloc(type, 0); if (!s) return NULL;
    s->mint = Py_NewRef(g_empty_str); s->_cfg = Py_NewRef(Py_None); s->_rep = Py_NewRef(Py_None);
    s->self_wallet = Py_NewRef(g_empty_str); s->dev_wallet = Py_NewRef(g_unk_dev);
    s->s01_holdings = PyDict_New(); s->wallet_cum_bought_tokens = PyDict_New(); s->wallet_cum_sold_tokens = PyDict_New();
    s->wallet_cum_buy_sol = PyDict_New(); s->wallet_net_tokens = PyDict_New(); s->_wallet_spl_out = PyDict_New();
    s->organic_buyers_seen = PySet_New(NULL); s->bottom30_holdings = PyDict_New();
    s->seen_burner_match = Py_NewRef(Py_None); s->seen_mm_whitelist_syndicate = Py_NewRef(Py_None);
    s->triggered_structures = PySet_New(NULL); s->_all_traders = PySet_New(NULL);
    s->_bundler_bridge_candidates = PySet_New(NULL); s->_spl_bridge_candidates = PySet_New(NULL); s->_sync_gas_buckets = PyDict_New();
    s->token_program = Py_NewRef(g_empty_str); s->creator = Py_NewRef(g_empty_str); s->token_name = Py_NewRef(g_empty_str); s->token_symbol = Py_NewRef(g_empty_str);
    s->live_purity_score = 100.0; s->_u10_counts = PyDict_New();
    s->behavioral_mev_wallets = PySet_New(NULL); s->_genesis_cobuy_wallets = PySet_New(NULL);
    s->win_cap = 64; s->win_buf = (Win10Item *)PyMem_Malloc(sizeof(Win10Item) * 64); s->win_head = s->win_tail = 0; return (PyObject *)s; }
static int TokenStateBase_init(TokenStateObj *s, PyObject *args, PyObject *kwds) { static char *kw[] = {"mint","cfg","reputation","self_wallet",NULL};
    PyObject *mint, *cfg, *rep, *sw = NULL; if (!PyArg_ParseTupleAndKeywords(args, kwds, "OOO|O", kw, &mint, &cfg, &rep, &sw)) return -1;
    Py_SETREF(s->mint, Py_NewRef(mint)); Py_SETREF(s->_cfg, Py_NewRef(cfg)); Py_SETREF(s->_rep, Py_NewRef(rep)); set_str_def(&s->self_wallet, sw);
    const char *ra[5] = {"seed_public_bots","_rolling_wallet_tokens","cabal_wallets","serial_rugger_wallets","syndicate_lookup"}; PyObject **rp = &s->_r_seed;
    for (int i = 0; i < 5; i++) { Py_XSETREF(rp[i], PyObject_GetAttrString(rep, ra[i])); PyErr_Clear(); } return 0; }
static void TokenStateBase_dealloc(TokenStateObj *s) {
    if (s->win_buf) { for (uint32_t i = s->win_head; i != s->win_tail; i = (i + 1) & (s->win_cap - 1)) Py_DECREF(s->win_buf[i].wallet); PyMem_Free(s->win_buf); }
    PyObject **p = &s->mint; for (int i = 0; i < 32; i++) Py_XDECREF(p[i]); Py_TYPE(s)->tp_free((PyObject *)s); }
static PyObject *ts_apply_event(TokenStateObj *self, PyObject *ev_o) {
    if (!PyObject_TypeCheck(ev_o, &ChainEventType)) { PyErr_SetString(PyExc_TypeError, "expected ChainEvent"); return NULL; }
    const CfgCache *cc = get_cfg_cache(self->_cfg); if (!cc) return NULL; RawTickFlags fl = apply_event_c(self, (ChainEventObj *)ev_o, cc);
    TickResObj *r = PyObject_New(TickResObj, &TickResType); if (!r) return NULL; r->is_valid_inner_swap = fl.valid_inner; r->is_outer_pool_swap = fl.outer_swap;
    r->migration_just_triggered = fl.mig; r->insider_sell_just_fired = fl.ins_sell; r->zero_buy_dump_just_fired = fl.zb_dump; return (PyObject *)r; }
static PyObject *ts_copy(TokenStateObj *src, PyObject *Py_UNUSED(ign)) {
    TokenStateObj *d = (TokenStateObj *)Py_TYPE(src)->tp_alloc(Py_TYPE(src), 0); if (!d) return NULL;
    memcpy((char *)d + sizeof(PyObject), (const char *)src + sizeof(PyObject), sizeof(TokenStateObj) - sizeof(PyObject));
    PyObject **sp = &src->mint, **dp = &d->mint; for (int i = 0; i < 32; i++) { if (!sp[i]) dp[i] = NULL;
        else if (i < 10) dp[i] = Py_NewRef(sp[i]);
        else if (PyDict_Check(sp[i])) dp[i] = PyDict_Copy(sp[i]);
        else if (PyAnySet_Check(sp[i])) dp[i] = PySet_New(sp[i]);
        else dp[i] = Py_NewRef(sp[i]); }
    d->win_buf = (Win10Item *)PyMem_Malloc(sizeof(Win10Item) * src->win_cap); memcpy(d->win_buf, src->win_buf, sizeof(Win10Item) * src->win_cap);
    for (uint32_t i = d->win_head; i != d->win_tail; i = (i + 1) & (d->win_cap - 1)) Py_INCREF(d->win_buf[i].wallet); return (PyObject *)d; }
static PyMemberDef TokenState_members[] = {
    M_OBJ(TokenStateObj,mint), M_OBJ(TokenStateObj,_cfg), M_OBJ(TokenStateObj,_rep), M_OBJ(TokenStateObj,self_wallet), M_OBJ(TokenStateObj,dev_wallet),
    M_LL(TokenStateObj,dev_prior_launches), M_BL(TokenStateObj,_dev_registered), M_BL(TokenStateObj,has_genesis_mint), M_DBL(TokenStateObj,minted_supply_ui),
    M_LL(TokenStateObj,genesis_slot), M_LL(TokenStateObj,genesis_ts), M_LL(TokenStateObj,last_event_slot), M_LL(TokenStateObj,last_event_ts),
    M_BL(TokenStateObj,is_graduated), M_BL(TokenStateObj,is_outer_pool), M_LL(TokenStateObj,valid_swap_count), M_DBL(TokenStateObj,cum_net_sol),
    M_BL(TokenStateObj,_opening_offset_applied), M_DBL(TokenStateObj,curve_pct), M_DBL(TokenStateObj,last_price_sol_per_m),
    M_DBL(TokenStateObj,cum_vwap_sol), M_DBL(TokenStateObj,cum_vwap_tokens_m), M_DBL(TokenStateObj,live_vwap_sol_per_m), M_DBL(TokenStateObj,peak_curve_pct),
    M_LL(TokenStateObj,peak_ts), M_LL(TokenStateObj,prior_peak_gap_sec), M_LL(TokenStateObj,_last_consol_break_ts), M_LL(TokenStateObj,_last_consol_dur_sec),
    M_DBL(TokenStateObj,outer_open_price_sol_per_m), M_DBL(TokenStateObj,outer_last_price_sol_per_m), M_DBL(TokenStateObj,outer_peak_price_sol_per_m),
    M_OBJ(TokenStateObj,s01_holdings), M_DBL(TokenStateObj,s01_init_tokens), M_DBL(TokenStateObj,s01_sold_tokens), M_BL(TokenStateObj,s01_first_sell_fired),
    M_DBL(TokenStateObj,insider_buy_sol), M_DBL(TokenStateObj,insider_sell_sol), M_LL(TokenStateObj,spl_transfer_count), M_BL(TokenStateObj,zero_buy_dump_seen),
    M_OBJ(TokenStateObj,wallet_cum_bought_tokens), M_OBJ(TokenStateObj,wallet_cum_sold_tokens), M_OBJ(TokenStateObj,wallet_cum_buy_sol),
    M_OBJ(TokenStateObj,wallet_net_tokens), M_OBJ(TokenStateObj,_wallet_spl_out), M_OBJ(TokenStateObj,organic_buyers_seen), M_LL(TokenStateObj,organic_buy_tx_count),
    M_LL(TokenStateObj,u10s_buyers), M_DBL(TokenStateObj,net10s_sol), M_DBL(TokenStateObj,buy10s_sol), M_DBL(TokenStateObj,sell10s_sol),
    M_LL(TokenStateObj,cur_slot), M_DBL(TokenStateObj,cur_slot_buy_sol), M_DBL(TokenStateObj,cur_slot_sell_sol), M_LL(TokenStateObj,_streak_pos_slots),
    M_LL(TokenStateObj,consec_inflow_slots), M_OBJ(TokenStateObj,bottom30_holdings), M_DBL(TokenStateObj,bottom30_init_tokens), M_DBL(TokenStateObj,bottom30_sold_tokens),
    M_DBL(TokenStateObj,cum_total_sol), M_DBL(TokenStateObj,cum_buy_sol), M_DBL(TokenStateObj,cum_wash_sol), M_DBL(TokenStateObj,cum_mev_sol),
    M_DBL(TokenStateObj,cum_cabal_buy_sol), M_DBL(TokenStateObj,cabal_net_tokens), M_DBL(TokenStateObj,live_purity_score), M_BL(TokenStateObj,seen_burner_empire_bridge),
    M_OBJ(TokenStateObj,seen_burner_match), M_OBJ(TokenStateObj,seen_mm_whitelist_syndicate), M_BL(TokenStateObj,seen_serial_rugger), M_LL(TokenStateObj,entry_count),
    M_BL(TokenStateObj,entry_triggered), M_OBJ(TokenStateObj,triggered_structures), M_OBJ(TokenStateObj,_all_traders), M_OBJ(TokenStateObj,_bundler_bridge_candidates),
    M_OBJ(TokenStateObj,_spl_bridge_candidates), M_OBJ(TokenStateObj,_sync_gas_buckets), M_LL(TokenStateObj,last_v_sol_lamports), M_LL(TokenStateObj,last_v_tok_raw),
    M_OBJ(TokenStateObj,token_program), M_OBJ(TokenStateObj,creator), M_LL(TokenStateObj,fee_bps_total), M_BL(TokenStateObj,is_cashback), M_BL(TokenStateObj,is_mayhem),
    M_BL(TokenStateObj,data_gap), M_OBJ(TokenStateObj,token_name), M_OBJ(TokenStateObj,token_symbol), M_BL(TokenStateObj,_eng_block_logged),
    M_OBJ(TokenStateObj,behavioral_mev_wallets), M_OBJ(TokenStateObj,_genesis_cobuy_wallets), {NULL} };
static PyMethodDef TokenState_methods[] = {{"apply_event",(PyCFunction)ts_apply_event,METH_O,NULL},{"__copy__",(PyCFunction)ts_copy,METH_NOARGS,NULL},{NULL}};
static PyTypeObject TokenStateBaseType = { PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.TokenStateBase", .tp_basicsize = sizeof(TokenStateObj),
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_BASETYPE, .tp_new = TokenStateBase_new, .tp_init = (initproc)TokenStateBase_init,
    .tp_dealloc = (destructor)TokenStateBase_dealloc, .tp_members = TokenState_members, .tp_methods = TokenState_methods, };
static inline int eval_gate_code_c(TokenStateObj *st, const CfgCache *cc, double min_disp) { if (st->dev_prior_launches > cc->l1_max) return 1;
    if (st->seen_burner_empire_bridge) return 2; if (st->spl_transfer_count > 0 || st->zero_buy_dump_seen) return 3; if (st->seen_serial_rugger) return 4;
    double sup_pct = (st->s01_init_tokens / cc->std_supply) * 100.0;
    double off_r = st->s01_init_tokens > 1.0 ? (st->s01_sold_tokens / st->s01_init_tokens) : (st->has_genesis_mint ? 1.0 : 0.85);
    if (sup_pct >= cc->l4_min_sup && off_r >= cc->l4_min_off && off_r <= cc->l4_max_off) return 5;
    double disp = (double)PySet_GET_SIZE(st->organic_buyers_seen) / (double)(st->organic_buy_tx_count > 1 ? st->organic_buy_tx_count : 1);
    return disp < min_disp ? 6 : 0; } static inline void record_telem_c(TokenStateObj *st, PyObject *tsets[9], int gcode) {
    if (!(st->_eng_telem_mask & 1)) { st->_eng_telem_mask |= 1; PySet_Add(tsets[0], st->mint); }
    if (st->seen_mm_whitelist_syndicate != Py_None && !(st->_eng_telem_mask & 256)) { st->_eng_telem_mask |= 256; PySet_Add(tsets[8], st->mint); } if (gcode > 0) {
        uint32_t bit = 1U << gcode; if (!(st->_eng_telem_mask & bit)) { st->_eng_telem_mask |= bit; PySet_Add(tsets[gcode], st->mint); }
        if (gcode == 2 && st->dev_prior_launches == 0 && !(st->_eng_telem_mask & 128)) { st->_eng_telem_mask |= 128; PySet_Add(tsets[7], st->mint); } } }
typedef struct { PyObject_HEAD vectorcallfunc vectorcall; PyObject *ctx; long long processed_events; } EngineRunnerObj;
static PyObject *engine_step_impl(EngineRunnerObj *runner, ChainEventObj *ev, PyObject *prog_o, PyObject *now_o) {
    PyObject *ctx = runner->ctx, *cfg = PyTuple_GET_ITEM(ctx, 0); const CfgCache *cc = get_cfg_cache(cfg); if (!cc) return NULL;
    PyObject *sgt = PyTuple_GET_ITEM(ctx, 1), *rej_set = PyTuple_GET_ITEM(sgt, 0), *ver_set = PyTuple_GET_ITEM(sgt, 1), *sup_dct = PyTuple_GET_ITEM(sgt, 2), *sg_obj = PyTuple_GET_ITEM(sgt, 3);
    PyObject *empty_ret = PyTuple_GET_ITEM(ctx, 15); if (PySet_Contains(rej_set, ev->mint) > 0) return Py_NewRef(empty_ret);
    Py_ssize_t mlen = 0; const char *ms = PyUnicode_AsUTF8AndSize(ev->mint, &mlen);
    int fast_sg_ok = (prog_o == Py_None || str_eq_lit(prog_o, PUMP_PID)) && ms && mlen >= 4 && memcmp(ms + mlen - 4, "pump", 4) == 0
                  && is_sol_quote_str(ev->quote_mint) && !(cc->reject_mayhem && ev->is_mayhem) && ev->kind != 8 && PyDict_Contains(sup_dct, ev->mint) == 0
                  && ((ev->kind != 1 && ev->kind != 2) || (ev->sol_amount <= cc->max_swap_sol && PySet_Contains(ver_set, ev->mint) > 0)); if (!fast_sg_ok) {
        PyObject *ok = PyObject_CallMethod(sg_obj, "allow_event", "OO", ev, prog_o); if (!ok) return NULL; int pass = PyObject_IsTrue(ok) > 0; Py_DECREF(ok);
        if (!pass) return Py_NewRef(empty_ret); }
    runner->processed_events++; PyObject *sw = PyTuple_GET_ITEM(ctx, 5), *trader = PyTuple_GET_ITEM(ctx, 6);
    if (is_nonempty_str(sw) && (ev->kind == 1 || ev->kind == 2) && str_eq_obj(ev->trader_wallet, sw)) {
        PyObject *r = PyObject_CallMethod(trader, "on_self_trade_event", "O", ev); Py_XDECREF(r); PyErr_Clear(); } PyObject *pools = PyTuple_GET_ITEM(ctx, 2);
    TokenStateObj *st = (TokenStateObj *)PyDict_GetItem(pools, ev->mint); if (!st) {
        st = (TokenStateObj *)PyObject_CallFunctionObjArgs(PyTuple_GET_ITEM(ctx, 3), ev->mint, cfg, PyTuple_GET_ITEM(ctx, 4), sw, NULL); if (!st) return NULL;
        PyDict_SetItem(pools, ev->mint, (PyObject *)st); Py_DECREF(st); }
    RawTickFlags fl = apply_event_c(st, ev, cc);
    if (fl.mig) { PyObject *r = PyObject_CallMethod(trader, "update_graduation_flag", "OO", st->mint, Py_True); Py_XDECREF(r); }
    PyObject *apos = PyTuple_GET_ITEM(ctx, 7), *pbuys = PyTuple_GET_ITEM(ctx, 8), *msigs = PyTuple_GET_ITEM(ctx, 9);
    PyObject *pexit = PyTuple_GET_SIZE(ctx) > 16 ? PyTuple_GET_ITEM(ctx, 16) : NULL;
    if ((PyDict_GET_SIZE(apos) > 0 && PyDict_Contains(apos, st->mint) > 0) || (PyDict_GET_SIZE(pbuys) > 0 && PyDict_Contains(pbuys, st->mint) > 0) || (PyDict_GET_SIZE(msigs) > 0 && PyDict_Contains(msigs, st->mint) > 0) || (pexit && PyDict_Check(pexit) && PyDict_GET_SIZE(pexit) > 0 && PyDict_Contains(pexit, st->mint) > 0)) {
        TickResObj *tr = PyObject_New(TickResObj, &TickResType); if (!tr) return NULL;
        tr->is_valid_inner_swap = fl.valid_inner; tr->is_outer_pool_swap = fl.outer_swap;
        tr->migration_just_triggered = fl.mig; tr->insider_sell_just_fired = fl.ins_sell; tr->zero_buy_dump_just_fired = fl.zb_dump;
        PyObject *upd = PyObject_CallMethod(trader, "on_tick", "OOLL", st, tr, ev->slot, ev->block_time); Py_DECREF(tr); if (!upd) return NULL;
        if (upd != Py_None) { PyObject *rv = PyObject_CallFunction(PyTuple_GET_ITEM(ctx, 14), "Oi", upd, 0); Py_XDECREF(rv); } Py_DECREF(upd); }
    if (!fl.valid_inner || ev->kind != 1 || st->is_outer_pool) return Py_NewRef(empty_ret);
    if (PyTuple_GET_ITEM(ctx, 12) == Py_True && !st->has_genesis_mint && PyDict_Contains(PyTuple_GET_ITEM(ctx, 13), st->mint) > 0) return Py_NewRef(empty_ret);
    PyObject *tsets_tup = PyTuple_GET_ITEM(ctx, 10), *tsets[9]; for (int i = 0; i < 9; i++) tsets[i] = PyTuple_GET_ITEM(tsets_tup, i);
    double min_cp_g = cc->s1_cmin < cc->s2_cmin ? cc->s1_cmin : cc->s2_cmin; long long min_sw_g = cc->s1_swaps < cc->s2_swaps ? cc->s1_swaps : cc->s2_swaps;
    if (st->curve_pct >= min_cp_g && st->valid_swap_count >= min_sw_g && !st->_eng_block_logged) {
        double mdisp = cc->s1_disp < cc->s2_disp ? cc->s1_disp : cc->s2_disp; if (cc->s3_disp < mdisp) mdisp = cc->s3_disp; int gc = eval_gate_code_c(st, cc, mdisp);
        record_telem_c(st, tsets, gc);
        if (gc > 0) { st->_eng_block_logged = 1; PyObject *rv = PyObject_CallFunction(PyTuple_GET_ITEM(ctx, 14), "OiL", st, gc, ev->slot); Py_XDECREF(rv); } }
    CircuitBreakerObj *cb = (CircuitBreakerObj *)PyTuple_GET_ITEM(ctx, 11); if (!cb->connected) return Py_NewRef(empty_ret);
    double now_ms = (now_o != Py_None) ? (PyFloat_CheckExact(now_o) ? PyFloat_AS_DOUBLE(now_o) : PyFloat_AsDouble(now_o)) : cb_now_ms(cb);
    if (now_ms - cb->_last_heartbeat_ms > (double)cb->max_lag_ms) return Py_NewRef(empty_ret);
    PyObject *ts_set = st->triggered_structures; int n_trig = (int)PySet_GET_SIZE(ts_set); if (n_trig >= 4) return Py_NewRef(empty_ret);
    double cp = st->curve_pct, pr = st->last_price_sol_per_m, vw = st->live_vwap_sol_per_m;
    long long el = (st->genesis_ts > 0 && ev->block_time > st->genesis_ts) ? (ev->block_time - st->genesis_ts) : 0; int no_trig = (n_trig == 0), maybe_fire = 0;
    double sup_pct = (st->s01_init_tokens / cc->std_supply) * 100.0, rem_tok = st->s01_init_tokens - st->s01_sold_tokens;
    double unex_pct = ((rem_tok > 0.0 ? rem_tok : 0.0) / cc->std_supply) * 100.0;
    double off_r = st->s01_init_tokens > 1.0 ? (st->s01_sold_tokens / st->s01_init_tokens) : (st->has_genesis_mint ? 1.0 : 0.85);
    double bsr = (st->buy10s_sol + 0.25) / (st->sell10s_sol + 0.25);
    if (cc->s1_en && (no_trig || PySet_Contains(ts_set, g_s1_str) == 0) && st->valid_swap_count >= cc->s1_swaps && cp >= cc->s1_cmin && cp <= cc->s1_cmax && (!cc->s1_vwap || pr >= vw)) {
        int gc1 = eval_gate_code_c(st, cc, cc->s1_disp); if (no_trig) record_telem_c(st, tsets, gc1);
        if (gc1 == 0 && st->u10s_buyers >= cc->s1_u10 && st->net10s_sol >= cc->s1_net10 && bsr >= cc->s1_bsr) {
            int ba = st->has_genesis_mint && el >= cc->s1_wa_min && el <= cc->s1_wa_max && PyDict_GET_SIZE(st->s01_holdings) >= cc->s1_min_w
                     && sup_pct >= cc->s1_smin && sup_pct <= cc->s1_smax && (cp < cc->s1_hc || sup_pct <= cc->s1_hcsmax) && off_r <= cc->s1_a_off;
            int bb = off_r >= cc->s1_b_off && unex_pct <= cc->s1_b_unex && st->consec_inflow_slots >= cc->s1_consec; if (ba || bb) maybe_fire = 1; } }
    if (!maybe_fire && cc->s2_en && (no_trig || PySet_Contains(ts_set, g_s2_str) == 0) && st->valid_swap_count >= cc->s2_swaps && cp >= cc->s2_cmin && cp <= cc->s2_cmax && !(st->has_genesis_mint && el > cc->s2_zsec && cp < cc->s2_zcp) && (!cc->s2_vwap || pr >= vw)) {
        int gc2 = eval_gate_code_c(st, cc, cc->s2_disp); if (no_trig) record_telem_c(st, tsets, gc2);
        if (gc2 == 0 && unex_pct <= cc->s2_unex && (cp < cc->s2_hc || unex_pct <= cc->s2_hc_unex) && PySet_GET_SIZE(st->organic_buyers_seen) >= cc->s2_org) {
            int b2a = st->u10s_buyers >= cc->s2_u10 && st->net10s_sol >= (cp < cc->s2_lc ? cc->s2_lc_net : cc->s2_net10) && bsr >= cc->s2_bsr && cp >= st->peak_curve_pct * cc->s2_peak_r;
            int b2b = cc->s2b_en && vw > 0.0 && pr >= vw * cc->s2b_vwap_r && st->peak_ts > 0 && st->u10s_buyers >= cc->s2b_u10 && st->net10s_sol >= cc->s2b_net10 && (!cc->s2b_zero_ins || !st->s01_first_sell_fired);
            if (b2a || b2b) maybe_fire = 1; } }
    if (!maybe_fire && cc->s3_en && (no_trig || PySet_Contains(ts_set, g_s3_str) == 0) && st->valid_swap_count >= cc->s3_swaps && cp >= cc->s3_cmin && cp <= cc->s3_cmax && !(st->has_genesis_mint && el > cc->s3_max_el) && (!cc->s3_vwap || pr >= vw)) {
        int gc3 = eval_gate_code_c(st, cc, cc->s3_disp); if (no_trig) record_telem_c(st, tsets, gc3);
        if (gc3 == 0 && unex_pct <= cc->s3_unex && st->live_purity_score >= cc->s3_pur && st->u10s_buyers >= cc->s3_u10 && st->net10s_sol >= cc->s3_net10 && cp >= st->peak_curve_pct * cc->s3_peak_r)
            maybe_fire = 1; }
    if (!maybe_fire && cc->gw_en && (no_trig || PySet_Contains(ts_set, g_gw_str) == 0) && st->valid_swap_count >= cc->s3_swaps && cp >= cc->gw_cmin && cp <= cc->gw_cmax) maybe_fire = 1;
    return maybe_fire ? PyObject_CallFunction(PyTuple_GET_ITEM(ctx, 14), "OiOO", st, -1, ev, now_o) : Py_NewRef(empty_ret); }
static PyObject *EngineRunner_vectorcall(PyObject *callable, PyObject *const *args, size_t nargsf, PyObject *kwnames) {
    Py_ssize_t nargs = PyVectorcall_NARGS(nargsf);
    PyObject *ev_o = nargs > 0 ? args[0] : NULL, *prog_o = nargs > 1 ? args[1] : Py_None, *now_o = nargs > 2 ? args[2] : Py_None; if (kwnames) {
        for (Py_ssize_t i = 0, nkw = PyTuple_GET_SIZE(kwnames); i < nkw; i++) {
            Py_ssize_t kl = PyUnicode_GET_LENGTH(PyTuple_GET_ITEM(kwnames, i)); PyObject *v = args[nargs + i];
            if (kl == 11) now_o = v; else if (kl == 10) prog_o = v; else if (kl == 2) ev_o = v; } }
    if (!ev_o || !PyObject_TypeCheck(ev_o, &ChainEventType)) { PyErr_SetString(PyExc_TypeError, "expected ChainEvent"); return NULL; }
    return engine_step_impl((EngineRunnerObj *)callable, (ChainEventObj *)ev_o, prog_o, now_o); }
static int EngineRunner_init(EngineRunnerObj *self, PyObject *args, PyObject *kwds) {
    PyObject *ctx; if (!PyArg_ParseTuple(args, "O", &ctx) || !PyTuple_CheckExact(ctx)) return -1;
    Py_XSETREF(self->ctx, Py_NewRef(ctx)); self->vectorcall = EngineRunner_vectorcall; return 0; }
static void EngineRunner_dealloc(EngineRunnerObj *s) { Py_XDECREF(s->ctx); Py_TYPE(s)->tp_free((PyObject *)s); }
static PyMemberDef EngineRunner_members[] = { M_OBJ(EngineRunnerObj,ctx), M_LL(EngineRunnerObj,processed_events), {NULL} }; static PyTypeObject EngineRunnerType = {
    PyVarObject_HEAD_INIT(NULL, 0) .tp_name = "pump_aegis._accel.EngineRunner", .tp_basicsize = sizeof(EngineRunnerObj),
    .tp_flags = Py_TPFLAGS_DEFAULT | Py_TPFLAGS_HAVE_VECTORCALL, .tp_new = PyType_GenericNew, .tp_init = (initproc)EngineRunner_init,
    .tp_dealloc = (destructor)EngineRunner_dealloc, .tp_call = PyVectorcall_Call, .tp_vectorcall_offset = offsetof(EngineRunnerObj, vectorcall), .tp_members = EngineRunner_members,
};
static PyObject *py_record_wallet_batch(PyObject *self, PyObject *args) { PyObject *roll_d, *roll_q, *traders, *mint_o; long long ts, win_sec, max_ev;
    if (!PyArg_ParseTuple(args, "OOOOLLL", &roll_d, &roll_q, &traders, &mint_o, &ts, &win_sec, &max_ev)) return NULL; if (!is_nonempty_str(mint_o)) Py_RETURN_NONE;
    PyObject *ts_o = PyLong_FromLongLong(ts), *it = PyObject_GetIter(traders), *app_fn = PyObject_GetAttrString(roll_q, "append"), *pop_fn = PyObject_GetAttrString(roll_q, "popleft"), *w;
    if (!ts_o || !it || !app_fn || !pop_fn) { Py_XDECREF(ts_o); Py_XDECREF(it); Py_XDECREF(app_fn); Py_XDECREF(pop_fn); return NULL; }
    while ((w = PyIter_Next(it))) { if (is_nonempty_str(w)) { PyObject *wd = PyDict_GetItem(roll_d, w);
            if (!wd) { wd = PyDict_New(); PyDict_SetItem(roll_d, w, wd); Py_DECREF(wd); } PyDict_SetItem(wd, mint_o, ts_o);
            PyObject *tup = PyTuple_Pack(3, ts_o, w, mint_o); PyObject *app = PyObject_CallOneArg(app_fn, tup); Py_XDECREF(app); Py_DECREF(tup); } Py_DECREF(w); }
    Py_DECREF(it); Py_DECREF(ts_o); Py_DECREF(app_fn); long long cutoff = ts - win_sec; while (PyObject_Length(roll_q) > 0) {
        PyObject *head = PySequence_GetItem(roll_q, 0); if (!head) { PyErr_Clear(); break; }
        long long hts = PyLong_AsLongLong(PyTuple_GET_ITEM(head, 0)); Py_DECREF(head); if (hts >= cutoff && PyObject_Length(roll_q) <= max_ev) break;
        PyObject *old = PyObject_CallNoArgs(pop_fn); if (!old) { PyErr_Clear(); break; }
        PyObject *ots = PyTuple_GET_ITEM(old, 0), *ow = PyTuple_GET_ITEM(old, 1), *om = PyTuple_GET_ITEM(old, 2), *wd = PyDict_GetItem(roll_d, ow); if (wd) {
            PyObject *cur = PyDict_GetItem(wd, om);
            if (cur && PyObject_RichCompareBool(cur, ots, Py_EQ) > 0) { PyDict_DelItem(wd, om); if (PyDict_GET_SIZE(wd) == 0) PyDict_DelItem(roll_d, ow); } }
        Py_DECREF(old); } Py_DECREF(pop_fn); Py_RETURN_NONE; }
static PyObject *py_fast_replay_token(PyObject *self, PyObject *args) { PyObject *runner_o, *mint_o, *dev_o, *cols, *hb_o; int has_gen; Py_ssize_t lo, hi;
    if (!PyArg_ParseTuple(args, "OOiOOnnO", &runner_o, &mint_o, &has_gen, &dev_o, &cols, &lo, &hi, &hb_o) || !PyObject_TypeCheck(runner_o, &EngineRunnerType)) return NULL;
    EngineRunnerObj *runner = (EngineRunnerObj *)runner_o; if (hi <= lo) Py_RETURN_NONE;
    PyObject *c[17]; for (int k = 0; k < 17; k++) c[k] = PyTuple_GET_ITEM(cols, k); if (has_gen) {
        int saw8 = 0; for (Py_ssize_t i = lo; i < hi; i++) if (PyLong_AS_LONG(PyList_GET_ITEM(c[0], i)) == 8) { saw8 = 1; break; } if (!saw8) {
            ChainEventObj *ge = alloc_blank_event(); Py_SETREF(ge->mint, Py_NewRef(mint_o)); ge->kind = 8; ge->slot = PyLong_AsLongLong(PyList_GET_ITEM(c[1], lo));
            ge->block_time = PyLong_AsLongLong(PyList_GET_ITEM(c[16], lo)); ge->token_amount_ui = 1e9;
            Py_SETREF(ge->ori_sender, Py_NewRef(dev_o)); Py_SETREF(ge->trader_wallet, Py_NewRef(dev_o));
            PyObject *r = engine_step_impl(runner, ge, Py_None, hb_o); Py_XDECREF(r); Py_DECREF(ge); if (!r) return NULL; } }
    ChainEventObj *ev = alloc_blank_event(); Py_SETREF(ev->mint, Py_NewRef(mint_o)); for (Py_ssize_t i = lo; i < hi; i++) {
        long tt = PyLong_AS_LONG(PyList_GET_ITEM(c[0], i)); ev->kind = (tt == 1 || tt == 2 || tt == 3 || tt == 8) ? (int)tt : 3;
        ev->slot = PyLong_AsLongLong(PyList_GET_ITEM(c[1], i)); ev->block_time = PyLong_AsLongLong(PyList_GET_ITEM(c[2], i));
        ev->seq_order = c[3] != Py_None ? PyLong_AsLongLong(PyList_GET_ITEM(c[3], i)) : 0;
        double sol = PyFloat_AS_DOUBLE(PyList_GET_ITEM(c[4], i)), tok = PyFloat_AS_DOUBLE(PyList_GET_ITEM(c[5], i));
        ev->sol_amount = sol; ev->token_amount_ui = tok; ev->raw_lamports = (long long)llround(sol * 1e9); ev->raw_token_units = (long long)llround(tok * 1e6);
        PyObject *w4[4] = {c[6]!=Py_None?PyList_GET_ITEM(c[6],i):Py_None, c[7]!=Py_None?PyList_GET_ITEM(c[7],i):Py_None, c[8]!=Py_None?PyList_GET_ITEM(c[8],i):Py_None, c[9]!=Py_None?PyList_GET_ITEM(c[9],i):Py_None};
        PyObject **dst4[4] = {&ev->trader_wallet, &ev->caller, &ev->receiver, &ev->ori_sender};
        for (int k = 0; k < 4; k++) set_str_def(dst4[k], w4[k] != Py_None ? w4[k] : NULL);
        ev->gas_lamports = c[10] != Py_None ? PyLong_AsLongLong(PyList_GET_ITEM(c[10], i)) : 5000;
        ev->is_outer_pool_hint = c[11] != Py_None ? (char)(PyList_GET_ITEM(c[11], i) == Py_True) : 0;
        ev->precomputed_price_sol_per_m = (c[12] != Py_None && PyList_GET_ITEM(c[12], i) != Py_None) ? PyFloat_AS_DOUBLE(PyList_GET_ITEM(c[12], i)) : NAN;
        ev->precomputed_vwap_sol_per_m  = (c[13] != Py_None && PyList_GET_ITEM(c[13], i) != Py_None) ? PyFloat_AS_DOUBLE(PyList_GET_ITEM(c[13], i)) : NAN;
        ev->precomputed_curve_pct       = (c[14] != Py_None && PyList_GET_ITEM(c[14], i) != Py_None) ? PyFloat_AS_DOUBLE(PyList_GET_ITEM(c[14], i)) : NAN;
        ev->precomputed_is_valid_swap   = (c[15] != Py_None && PyList_GET_ITEM(c[15], i) != Py_None) ? (int8_t)(PyList_GET_ITEM(c[15], i) == Py_True) : -1;
        PyObject *r = engine_step_impl(runner, ev, Py_None, hb_o); if (!r) { Py_DECREF(ev); return NULL; } Py_DECREF(r); } Py_DECREF(ev); Py_RETURN_NONE; }
static PyObject *py_bind_enums(PyObject *self, PyObject *args) { PyObject *ek, *shs = Py_None; if (!PyArg_ParseTuple(args, "O|O", &ek, &shs)) return NULL;
    int vals[] = {1, 2, 3, 8, 9}; for (int i = 0; i < 5; i++) { PyObject *v = PyObject_CallFunction(ek, "i", vals[i]); if (v) Py_XSETREF(g_ev_kinds[vals[i]], v); }
    if (shs != Py_None) Py_XSETREF(g_shs_cls, Py_NewRef(shs)); Py_RETURN_NONE; }
static PyMethodDef AccelMethods[] = {
    {"b58encode_32",py_b58encode_any,METH_O,NULL}, {"b58encode_any",py_b58encode_any,METH_O,NULL}, {"b58decode",py_b58decode,METH_O,NULL},
    {"decode_anchor_log",(PyCFunction)py_decode_anchor_log,METH_VARARGS|METH_KEYWORDS,NULL},
    {"decode_program_logs",(PyCFunction)(void(*)(void))py_decode_program_logs,METH_FASTCALL|METH_KEYWORDS,NULL},
    {"fast_parse_ws_logs",(PyCFunction)(void(*)(void))py_fast_parse_ws_logs,METH_FASTCALL,NULL},
    {"record_wallet_batch",py_record_wallet_batch,METH_VARARGS,NULL}, {"fast_replay_token",py_fast_replay_token,METH_VARARGS,NULL},
    {"bind_enums",py_bind_enums,METH_VARARGS,NULL}, {NULL,NULL,0,NULL} };
static struct PyModuleDef AccelModule = { PyModuleDef_HEAD_INIT, "_accel", "Pump-Aegis v3 C99 HFT Kernel", -1, AccelMethods };
PyMODINIT_FUNC PyInit__accel(void) { init_tables();
    if (PyType_Ready(&ChainEventType) < 0 || PyType_Ready(&RawEnvType) < 0 || PyType_Ready(&TickResType) < 0 || PyType_Ready(&CircuitBreakerType) < 0
        || PyType_Ready(&TokenStateBaseType) < 0 || PyType_Ready(&EngineRunnerType) < 0 || PyType_Ready(&StreamIngestorType) < 0) return NULL;
    g_empty_str = PyUnicode_InternFromString(""); g_unk_dev = PyUnicode_InternFromString("UNKNOWN_DEV"); g_ws_str = PyUnicode_InternFromString("ws_logs");
    g_mig_auth = PyUnicode_InternFromString("39azUYFWPz3VHgKCf3VChUwbpURdCHRxjWVowf5jUJjg");
    g_bc_pda = PyUnicode_InternFromString("BONDING_CURVE_PDA"); g_mig_pda = PyUnicode_InternFromString("MIGRATION_PDA");
    g_leg_tok = PyUnicode_InternFromString("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"); g_zero_pk = PyUnicode_InternFromString(ZERO_PK);
    g_s1_str = PyUnicode_InternFromString("S1"); g_s2_str = PyUnicode_InternFromString("S2"); g_s3_str = PyUnicode_InternFromString("S3");
    g_gw_str = PyUnicode_InternFromString("GRAD_WATCH"); g_fa_str = PyUnicode_InternFromString("first_arrivals");
    PyObject *m = PyModule_Create(&AccelModule); if (!m) return NULL;
    PyModule_AddObjectRef(m, "ChainEvent", (PyObject *)&ChainEventType); PyModule_AddObjectRef(m, "RawTxEnvelope", (PyObject *)&RawEnvType);
    PyModule_AddObjectRef(m, "TickUpdateResult", (PyObject *)&TickResType); PyModule_AddObjectRef(m, "StreamCircuitBreaker", (PyObject *)&CircuitBreakerType);
    PyModule_AddObjectRef(m, "TokenStateBase", (PyObject *)&TokenStateBaseType); PyModule_AddObjectRef(m, "EngineRunner", (PyObject *)&EngineRunnerType);
    PyModule_AddObjectRef(m, "StreamIngestor", (PyObject *)&StreamIngestorType); return m; }
