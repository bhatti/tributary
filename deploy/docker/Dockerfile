# SPDX-License-Identifier: AGPL-3.0-or-later
#
# Runtime image: one non-root process, no shell, no package manager. The binary is built by
# scripts/build-linux-binary.sh (Debian 12 userland, matching this base) and copied in.
FROM gcr.io/distroless/cc-debian12:nonroot
COPY tributary /usr/local/bin/tributary
USER 65532:65532
ENTRYPOINT ["/usr/local/bin/tributary"]
