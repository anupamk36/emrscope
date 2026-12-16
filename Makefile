.PHONY: ui-build

ui-build:
	cd frontend && npm ci && npm run build
