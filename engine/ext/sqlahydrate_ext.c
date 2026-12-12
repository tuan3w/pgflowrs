/* sqlahydrate: a CPython C extension over the sqlahydrate Rust library.
 *
 * `import sqlahydrate` then:
 *   results = sqlahydrate.run_batch(dsn, corpus_dir)
 *     -> list of {"id": str, "outputs": [str, ...] | "error": str}
 *
 * The heavy lifting (connection, private schema, shared tables, folded seed,
 * per-scenario transaction, canonical JSON) is the Rust `sqlahydrate` lib; this
 * file only marshals CPython objects to/from the `ffi_*` C ABI and builds the
 * Python result. The Rust side owns a tokio runtime per call, so no async is
 * exposed to Python.
 *
 * Built as a CPython extension (NOT PyO3): the target interpreter is a
 * free-threaded 3.14 build, which plain PyO3 cannot target, and the C API is
 * stable across the GIL/no-GIL boundary for this call pattern.
 */

#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <stdlib.h>
#include <string.h>

/* Rust FFI (linked from libsqlahydrate.so). */
typedef struct {
    int kind;            /* 0 = outputs, 1 = error */
    unsigned char *scenario_id;
    unsigned char *json;
    size_t json_len;
} FfiOutcome;

extern void *ffi_batch_connect(const unsigned char *dsn, unsigned char **err);
extern FfiOutcome *ffi_batch_run(void *handle, const unsigned char *path);
extern unsigned char *ffi_batch_run_dir(void *handle, const unsigned char *dir);
extern void ffi_batch_free(void *handle);
extern void ffi_outcome_free(FfiOutcome *out);
extern void ffi_free_string(unsigned char *s);

static void set_error(const char *fmt, ...) {
    char buf[512];
    va_list ap;
    va_start(ap, fmt);
    vsnprintf(buf, sizeof(buf), fmt, ap);
    va_end(ap);
    PyErr_SetString(PyExc_RuntimeError, buf);
}

/* run_batch(dsn: str, corpus_dir: str) -> list[dict]
 *
 * Runs every *.json scenario under corpus_dir through one connection and one
 * private schema, and returns one dict per scenario in sorted-file order:
 *   {"id": <scenario_id>, "outputs": [<canonical bytes>, ...]}   on success
 *   {"id": <scenario_id>, "error": <message>}                    on failure
 * The caller compares `outputs` against the oracle's references byte for byte.
 */
static PyObject *sqlahydrate_run_batch(PyObject *self, PyObject *args) {
    const char *dsn, *corpus;
    if (!PyArg_ParseTuple(args, "ss", &dsn, &corpus)) {
        return NULL;
    }

    /* The Rust side blocks on a tokio runtime that may spawn worker threads;
     * on a free-threaded build those threads can need the GIL, so release it
     * around every blocking FFI call. */
    unsigned char *err = NULL;
    void *handle;
    unsigned char *result;
    /* One GIL-free region for the whole blocking sequence: the tokio runtime
     * the Rust side blocks on spawns and joins threads, and on a free-threaded
     * build any of them may need the interpreter lock mid-call. */
    Py_BEGIN_ALLOW_THREADS
    handle = ffi_batch_connect((const unsigned char *)dsn, &err);
    if (handle) {
        result = ffi_batch_run_dir(handle, (const unsigned char *)corpus);
        ffi_batch_free(handle);
    } else {
        result = NULL;
    }
    Py_END_ALLOW_THREADS
    if (!handle) {
        set_error("connect failed: %s", err ? (char *)err : "unknown");
        if (err) ffi_free_string(err);
        return NULL;
    }
    if (!result) {
        set_error("run_batch failed");
        return NULL;
    }

    /* The Rust side returns a JSON array of outcome objects; parse it with the
     * C API's json module so the Python caller gets plain dicts/lists/strs. */
    PyObject *mod = PyImport_ImportModule("json");
    if (!mod) {
        ffi_free_string(result);
        return NULL;
    }
    PyObject *loads = PyObject_GetAttrString(mod, "loads");
    Py_DECREF(mod);
    if (!loads) {
        ffi_free_string(result);
        return NULL;
    }
    PyObject *json_str = PyUnicode_DecodeUTF8((char *)result, strlen((char *)result), NULL);
    ffi_free_string(result);
    if (!json_str) {
        Py_DECREF(loads);
        return NULL;
    }
    PyObject *list = PyObject_CallFunctionObjArgs(loads, json_str, NULL);
    Py_DECREF(json_str);
    Py_DECREF(loads);
    return list;
}

/* run_scenario(dsn: str, scenario_path: str) -> list[str] | raise
 *
 * Runs ONE scenario on its own connection and returns its canonical outputs, or
 * raises RuntimeError with the scenario-level error. Useful for a single
 * scenario without paying the batch's schema setup.
 */
static PyObject *sqlahydrate_run_scenario(PyObject *self, PyObject *args) {
    const char *dsn, *path;
    if (!PyArg_ParseTuple(args, "ss", &dsn, &path)) {
        return NULL;
    }
    unsigned char *err = NULL;
    void *handle;
    FfiOutcome *out;
    Py_BEGIN_ALLOW_THREADS
    handle = ffi_batch_connect((const unsigned char *)dsn, &err);
    if (handle) {
        out = ffi_batch_run(handle, (const unsigned char *)path);
        ffi_batch_free(handle);
    } else {
        out = NULL;
    }
    Py_END_ALLOW_THREADS
    if (!handle) {
        set_error("connect failed: %s", err ? (char *)err : "unknown");
        if (err) ffi_free_string(err);
        return NULL;
    }
    if (!out) {
        set_error("run_scenario allocation failed");
        return NULL;
    }
    PyObject *result = NULL;
    if (out->kind == 0 && out->json) {
        PyObject *mod = PyImport_ImportModule("json");
        if (mod) {
            PyObject *loads = PyObject_GetAttrString(mod, "loads");
            Py_DECREF(mod);
            if (loads) {
                PyObject *js = PyUnicode_DecodeUTF8((char *)out->json, strlen((char *)out->json), NULL);
                if (js) {
                    result = PyObject_CallFunctionObjArgs(loads, js, NULL);
                    Py_DECREF(js);
                }
                Py_DECREF(loads);
            }
        }
    } else {
        set_error("scenario error: %s", out->json ? (char *)out->json : "unknown");
    }
    ffi_outcome_free(out);
    return result;
}

static PyMethodDef sqlahydrate_methods[] = {
    {"run_batch", sqlahydrate_run_batch, METH_VARARGS,
     "run_batch(dsn, corpus_dir) -> list[dict] of per-scenario outcomes."},
    {"run_scenario", sqlahydrate_run_scenario, METH_VARARGS,
     "run_scenario(dsn, scenario_path) -> list[str] canonical outputs."},
    {NULL, NULL, 0, NULL},
};

static struct PyModuleDef sqlahydrate_module = {
    PyModuleDef_HEAD_INIT,
    "sqlahydrate",
    "Rust port of the SQLAlchemy hydration path, as an importable library.",
    -1,
    sqlahydrate_methods,
    NULL, NULL, NULL, NULL,
};

PyMODINIT_FUNC PyInit_sqlahydrate(void) {
    return PyModule_Create(&sqlahydrate_module);
}