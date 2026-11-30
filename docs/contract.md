# CloudSSH provider contract

This package implements the published @opencoredev/sandbox-sdk 1.0.3 Provider interface and merged Raft executable plugin protocol 1, inspected at 954b5ae499324144f35362c589d2264f872e617a.

## Ownership and provisioning

The installed Microck/workssh-relay cloud helper owns provisioning. The provider invokes its existing CLI, never copies its provisioner or modifies that checkout. Every provider sandbox has a private controller directory, a journal, one dedicated helper session, one VM, a key and labels. Credentials remain in the helper's existing auth stores or inherited environment. JSON state is validated and atomically replaced with mode 0600 inside mode 0700 directories. Failed or uncertain creation retains its ID and journal for explicit cleanup, never retries a mutation or allocates a replacement.

Create rejects unsupported resizing, non-all networking policy, ports, snapshots and idle expiry before allocation. It defaults to GPT-6 Luna at normal speed, with no model fallback. Credit use requires allowCredits=true. Existing-credit authorization for development tests does not grant the package standing spending consent.

## Lifecycle limits

Only disposable cloud sessions are supported. Create timeoutMs defaults to 600000 and accepts integer milliseconds from 60000 through 2592000000, matching Raft's 30-day bound. This is a caller-authorized access window, not a provider uptime, VM deletion or billing guarantee. Creation and the helper share the exact absolute deadline, including provisioning time. The platform can reclaim the VM earlier. No controller timer guarantees remote VM deletion after the caller exits. Explicit destroy invokes helper down, which must confirm owned resource deletion and offline runtime. close detaches SSH, not the cloud VM. There is no pause, snapshot, terminal resize, preview or size capability. Key lookup is best-effort within one controller state directory. It does not promise cross-controller uniqueness.

The helper journals an allocation intent before requesting a thread. An intent with neither a thread ID nor a runtime ID is not an allocated VM and cannot have an offline-status observation. Destroy may close that record only after the helper has confirmed all owned cloud resources deleted. Any assigned thread or runtime still requires explicit offline evidence; incomplete or inconsistent cleanup remains an error.

Expired access is not a missing sandbox and never authorizes replacement. Explicit provider.reconnect(id, { timeoutMs, signal }) or raft resume BOX --ttl SECONDS requests another bounded SSH agent on the same runtime with the same host pin. It requires normal task approval and allowance checks. It does not restart the VM, change its creation identity or labels, or renew access during exec. A still-running agent keeps its existing deadline; the adapter records the actual confirmed deadline, not the requested one. Failed or uncertain recovery leaves the prior access deadline unchanged and never retries a mutation. Busy leases and deleted or partially deleted sessions block recovery.

### Resume-only keepalive

`keepAlive: true` in provider or Raft location options enables native resume-only maintenance by default for newly created boxes. The default remains false. The per-create `cloudssh.keepAlive` label accepts exactly `"true"` or `"false"` and overrides that default. `provider.keepAlive(id, enabled)` and the executable's `keepalive` management command change an existing box explicitly; reading its status never enables maintenance.

Maintenance uses a task-owned Linux user-systemd service, independent of the SDK or CLI process. Enabling requires a reachable user manager and an installed helper advertising its native `keepalive` command; unsupported controllers fail before allocation. The service starts with a native resume, then resumes every two hours within the existing access deadline. It does not call model-assisted `resume`, start turns, consume a configured paid-credit fallback, reinstall SSH, extend expiry or allocate replacements.

Each attempt records an issued marker before sending the request, checks the original helper session/thread/runtime/host pin and unchanged completed latest turn, and stops on error or uncertain outcome without retry. SSH health uses the normal exclusive client lease; an already attached client is reported as busy rather than displaced. Other SSH errors stop maintenance. Explicit recovery and destroy stop the owned worker before helper mutation; successful explicit recovery can start maintenance again within its confirmed access window.

Expiry stops the service, not the cloud VM. Destroy still requires confirmed helper deletion. Closing the SDK handle leaves maintenance running. The controller host and its user manager must stay available; no host-reboot, user-manager restart, indefinite uptime or already-suspended-guest recovery guarantee is made. Status distinguishes requested maintenance, last observed success, failed/expired/stopped maintenance and current manager state. Credentials stay in existing auth stores; service arguments contain only the controller registry and box identity.


## Exec and files

A pinned, public-key-authenticated SSH connection multiplexes independent exec/control channels. A private cross-process lease prevents a second provider process taking over the relay's single client slot. Busy and stale leases fail explicitly; they are never silently stolen.

Guest exec uses a fixed Python supervisor with one new process group per command. Command, environment and stdin travel in stdin JSON, never shell-concatenated secret values. Streams arrive live and stdin is closed after its supplied payload. Timeout and abort kill the whole guest group and confirm termination before a result settles. Loss of transport reports uncertainty, not a falsely confirmed cancellation. Files use binary-safe transfers, preserve lstat types, and write atomically with optional POSIX mode.

Interactive Raft SSH uses the same independent host pin and public-key identity, forwards terminal input/output, restores the local terminal on every exit, and releases its client lease. The upstream SSH server acknowledges resize requests but does not apply them; remote terminal resizing is not guaranteed.

Detached Raft jobs have private guest supervisors and process groups independent of the connection. They close stdin, preserve literal argv, retain at most the first 1 MiB of combined output with a dropped-byte counter, and cannot outlive the declared sandbox lifetime. Cancellation confirms owned child-group termination. Status/logs refresh and cache private controller records; explicit destruction collects/cancels jobs before revoking the VM. Cached terminal results remain available for seven days after completion, including after explicit destruction. Unexpected platform reclaim can lose output not yet retrieved; an unconfirmed outcome is interrupted or an error, never fabricated completion.

Recursive transfers publish a complete new directory with an existing parent and never merge or overwrite destinations, including symlinks. They preserve files, executable modes, empty directories, internal hardlinks and safe relative symlinks. Traversal, escaping links, special files and unsupported archive members are rejected before publication. Transfers use bounded chunks rather than loading an arbitrary tree into memory.

## Raft

The executable advertises new, run, resume, list, info, exec, ssh, upload, download, logs, status, cancel, usage, capacity, doctor, gc and destroy. describe is side-effect-free and requires no credentials. Literal argv is POSIX-quoted once, stdout carries normal results and guest output, stderr carries diagnostics, and guest exit codes are preserved. All box operations check SDK and Raft location labels before connection or mutation. Unsupported options fail before allocating anything. Global raft --json is owned by Raft, not nested by the plugin. Cancellation is bounded locally and preserves unknown remote outcomes for inspection.

Run creates one disposable VM with keepalive disabled and reports the journaled handle before calling the cloud helper. It supports Git-filtered push, explicit whole-tree push, and directory pulls after a command exits, including nonzero exits. It attempts explicit destruction on every exit path. If deletion cannot be confirmed, the handle remains available for manual destruction. Raft can terminate the plugin process group before provider cleanup completes on timeout or interrupt.

Capacity reports no configured local VM-count limit and unknown provider total, remaining slots and quota, never infinity or a guessed eight-VM cap. Usage and info measure the connected guest's actual cgroup CPU/memory and filesystem counters. List and doctor probe live health for available ready sessions; recorded readiness is distinguished from live reachability. gc explicitly destroys only expired sessions owned by the selected Raft location; no offline-controller deletion guarantee is implied. Raft resume restores bounded SSH access only, not a paused VM or process memory. Persistent boxes, snapshots, resizing and forwarding remain unsupported.

## Verification

Permanent tests use the actual published SDK and actual SSH/guest subprocesses under disposable state, not module mocks. Cloud provisioning and the helper's API behavior require separately authorized live testing. Local fixture coverage cannot prove cloud uptime, quota exemption, or provider-side hard expiry.
