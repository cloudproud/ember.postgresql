# Vendored from cloudproud/ember.runtime. Define RUNTIME_ASSETS before including.
RUNTIME_DIR := $(CURDIR)/data/runtime
RUNTIME_URL := https://github.com/cloudproud/ember.runtime/releases/download

.PHONY: runtime runtime-update
# Only an explicit update trusts a new release. Review and commit both pin files together.
runtime-update:
	@test -n "$(VERSION)" && printf '%s\n' "$(VERSION)" | grep -Eq '^v[0-9]+\.[0-9]+\.[0-9]+$$'
	@$(MAKE) --no-print-directory runtime UPDATE_RUNTIME=1

runtime:
	@set -eu; mkdir -p data; tmp=$$(mktemp -d data/.runtime.XXXXXX); trap 'rm -rf "$$tmp"' EXIT; \
	  if [ '$(UPDATE_RUNTIME)' = 1 ]; then version='$(VERSION)'; else version=$$(cat runtime.version); fi; \
	  fetch() { if [ -n '$(RUNTIME_SOURCE)' ]; then cp "$(RUNTIME_SOURCE)/$$1" "$$tmp/$$1"; \
	    else curl --proto '=https' -fsSL --retry 3 "$(RUNTIME_URL)/$$version/$$1" -o "$$tmp/$$1"; fi; }; \
	  sums=runtime.sha256; \
	  if [ '$(UPDATE_RUNTIME)' = 1 ]; then \
	    fetch SHA256SUMS; sums="$$tmp/SHA256SUMS"; \
	    if [ -z '$(RUNTIME_SOURCE)' ]; then \
	      fetch SHA256SUMS.sigstore.json; \
	      cosign verify-blob-attestation --bundle "$$tmp/SHA256SUMS.sigstore.json" \
	        --certificate-identity "https://github.com/cloudproud/ember/.github/workflows/release.yml@refs/tags/runtime/$$version" \
	        --certificate-oidc-issuer https://token.actions.githubusercontent.com \
	        --type https://github.com/cloudproud/ember.runtime/manifest/v1 "$$sums"; \
	      rm "$$tmp/SHA256SUMS.sigstore.json"; \
	    fi; \
	  fi; \
	  mkdir -p data/.downloads; \
	  for asset in $(RUNTIME_ASSETS); do \
	    digest=$$(awk -v file="$$asset" '$$2 == file { print $$1 }' "$$sums"); \
	    test "$${#digest}" = 64 && echo "$$digest" | grep -Eq '^[0-9a-f]{64}$$' || { echo "Invalid or missing digest for $$asset" >&2; exit 1; }; \
	    printf '%s  %s\n' "$$digest" "$$asset" >> "$$tmp/pins"; \
	    if [ ! -f "data/.downloads/$$digest" ]; then \
	      fetch "$$asset"; \
	      printf '%s  %s\n' "$$digest" "$$tmp/$$asset" | sha256sum -c -; \
	      mv "$$tmp/$$asset" "data/.downloads/$$digest"; \
	    else printf '%s  %s\n' "$$digest" "data/.downloads/$$digest" | sha256sum -c - >/dev/null; fi; \
	    case "$$asset" in \
	      *.tar.gz) tar -xzf "data/.downloads/$$digest" -C "$$tmp" ;; \
	      *) ln "data/.downloads/$$digest" "$$tmp/$$asset" ;; \
	    esac; \
	  done; \
	  if [ '$(UPDATE_RUNTIME)' = 1 ]; then mv "$$tmp/pins" runtime.sha256; printf '%s\n' "$$version" > runtime.version; fi; \
	  rm -f "$$tmp/pins" "$$tmp/SHA256SUMS"; rm -rf data/runtime; mv "$$tmp" data/runtime
