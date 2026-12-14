// Experimental CPython 3.12 product for generated, finite LSA matrices.
// Compile without reassociation, contraction or fast math. Hold the GIL
// while inspecting Python sequences. Reject arbitrary numeric conversions.
#define PY_SSIZE_T_CLEAN
#include <Python.h>
#include <math.h>

static PyObject *product(PyObject *self, PyObject *args) {
    PyObject *matrix, *vector;
    if (!PyArg_ParseTuple(args, "O!O!", &PyList_Type, &matrix, &PyList_Type, &vector)) {
        return NULL;
    }
    Py_ssize_t n = PyList_GET_SIZE(vector);
    if (n != PyList_GET_SIZE(matrix)) {
        PyErr_SetString(PyExc_ValueError, "matrix dimensions differ");
        return NULL;
    }
    PyObject *out = PyList_New(n);
    if (!out) return NULL;
    for (Py_ssize_t i = 0; i < n; i++) {
        PyObject *row = PyList_GET_ITEM(matrix, i);
        if (!PyList_CheckExact(row) || PyList_GET_SIZE(row) != n) {
            Py_DECREF(out);
            PyErr_SetString(PyExc_ValueError, "expected a square float matrix");
            return NULL;
        }
        double sum = 0.0, err = 0.0;
        for (Py_ssize_t j = 0; j < n; j++) {
            PyObject *left = PyList_GET_ITEM(row, j);
            PyObject *right = PyList_GET_ITEM(vector, j);
            if (!PyFloat_CheckExact(left) || !PyFloat_CheckExact(right)) {
                Py_DECREF(out);
                PyErr_SetString(PyExc_TypeError, "expected float matrix and vector");
                return NULL;
            }
            // Neumaier compensated summation, in the same order as sum(map(mul,...)).
            double term = PyFloat_AS_DOUBLE(left) * PyFloat_AS_DOUBLE(right);
            double next = sum + term;
            err += fabs(sum) >= fabs(term) ? (sum - next) + term : (term - next) + sum;
            sum = next;
        }
        PyObject *value = PyFloat_FromDouble(err != 0.0 && isfinite(err) ? sum + err : sum);
        if (!value) {
            Py_DECREF(out);
            return NULL;
        }
        PyList_SET_ITEM(out, i, value);
    }
    return out;
}

static PyMethodDef methods[] = {
    {"product", product, METH_VARARGS, "Compensated matrix-vector product."},
    {NULL, NULL, 0, NULL}
};

static struct PyModuleDef module = {
    PyModuleDef_HEAD_INIT, "_lsa_product", NULL, -1, methods
};

PyMODINIT_FUNC PyInit__lsa_product(void) {
    return PyModule_Create(&module);
}
