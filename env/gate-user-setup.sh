#!/bin/bash
# gate-user-setup.sh: one-time setup of the non-root user `gate' that runs the publication gate.
# The gate stops at its first failing group, and two library tests (a write-protected save, an
# unwritable byte-compile target) cannot fail as root, as they do on CI's runner user.  The user gets
# its own copy of the 1.100.0 toolchain and the crate registry (root's home is 0700), and
# /home/gate/emacs links to GNU's build, cli_parity's ../emacs/src/emacs from /home/gate/val.
set -e
id gate >/dev/null 2>&1 || useradd -m -s /bin/bash gate
mkdir -p /home/gate/toolchain /home/gate/.cargo /home/gate/out
[ -d /home/gate/toolchain/1.100.0 ] || cp -a /root/.rustup/toolchains/1.100.0-x86_64-unknown-linux-gnu /home/gate/toolchain/1.100.0
[ -d /home/gate/.cargo/registry ] || cp -a /root/.cargo/registry /home/gate/.cargo/registry
[ -e /home/gate/emacs ] || ln -s /home/user/emacs /home/gate/emacs
chown -R gate:gate /home/gate/toolchain /home/gate/.cargo /home/gate/out
chown -h gate:gate /home/gate/emacs
runuser -u gate -- git config --global --add safe.directory '*'
echo GATE-USER-READY
