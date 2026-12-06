# Development targets for Rducknng. Run from r/Rducknng.
PKG := Rducknng
VERSION := $(shell awk -F': *' '/^Version:/ {print $$2}' DESCRIPTION)
TARBALL := $(PKG)_$(VERSION).tar.gz
LIB ?= /tmp/rducknng-lib

.PHONY: bootstrap rd build install test check readme clean

bootstrap:
	Rscript bootstrap.R

rd:
	Rscript -e 'roxygen2::roxygenize(".", load_code = roxygen2::load_source)'

build:
	R CMD build .

install: build
	mkdir -p $(LIB)
	R CMD INSTALL --library=$(LIB) $(TARBALL)

test: install
	R_LIBS=$(LIB) Rscript -e 'tinytest::test_package("$(PKG)")'

check: build
	R CMD check --as-cran --no-manual $(TARBALL)

readme: install
	R_LIBS=$(LIB) Rscript -e 'rmarkdown::render("README.Rmd", output_format = rmarkdown::github_document(html_preview = FALSE))'

clean:
	rm -rf $(PKG)_*.tar.gz $(PKG).Rcheck inst/ducknng_extension/build src/*.o src/*.so src/*.dll
