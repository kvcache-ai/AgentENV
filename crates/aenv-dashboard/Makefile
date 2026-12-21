.PHONY: web bundle test
NSH ?= nsh

node_modules/.installed: package.json package-lock.json
	npm ci --ignore-scripts --no-audit --no-fund
	touch $@

web: node_modules/.installed
	$(NSH) check .
	$(NSH) package --target web . --out dist
	node package.cjs

bundle: web
	node package.cjs --embed

test: bundle
	node --test tests/*.cjs
