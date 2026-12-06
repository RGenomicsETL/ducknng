#include <stddef.h>

#include <R_ext/Rdynload.h>
#include <R_ext/Visibility.h>

/*
 * Rducknng has no compiled R entry points. This library makes R treat the
 * installed package as platform-specific, which it is: configure builds a
 * native DuckDB extension into inst/ducknng_extension/build/.
 */
void attribute_visible
R_init_Rducknng(DllInfo *dll)
{
	R_registerRoutines(dll, NULL, NULL, NULL, NULL);
	R_useDynamicSymbols(dll, FALSE);
}
