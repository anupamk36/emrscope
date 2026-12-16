.PHONY: ui-build dist

DIST_DIR ?= dist

ui-build:
	cd frontend && npm ci && npm run build

# Build the sdist and wheel with the UI inside, and fail if the newest wheel lacks it.
dist: ui-build
	uv build -o $(DIST_DIR)
	@wheel=$$(ls -t $(DIST_DIR)/*.whl | head -n 1); \
	if python3 -m zipfile -l "$$wheel" | grep -q 'emrscope/web/index.html'; then \
		echo "OK: $$wheel contains emrscope/web/index.html"; \
	else \
		echo "ERROR: $$wheel has no emrscope/web/index.html; the dashboard UI would be missing" >&2; \
		exit 1; \
	fi
