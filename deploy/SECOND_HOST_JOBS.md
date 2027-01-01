# CPU jobs on the second host: install and uninstall (R37)

What this sets up: pastore on the workstation may start a CPU job on the second host (policy role
`executor`) through one SSH key that can run one program there, `pastore_job_host.py`, with five commands:
`start`, `status`, `stop`, `fetch`, `clean`, each with one run id (`status` alone lists the runs). A job
runs as a transient service of the user's own systemd, in `pastorejobs.slice`. No sudo, no new open port,
no change to the model server on that host.

What the key is worth, said plainly: it runs whatever job pastore sends, as `<user>`, so holding it is
the same as a login of that user without a terminal and without forwarding. The slice bounds the CPU and
the memory the jobs use together, and each run has its time limit; nothing bounds how much disk a job
fills, or what it may read or write among that user's files, on that host or over that user's own network
access. There is no list of allowed programs and no second account, by the owner's decision of 2026-12-31
(D-074). Send there only the jobs of consumers you would run by hand as that user.

Nothing here is run by the repo or by an agent. Every step is the owner's, in this order. `<user>` is the
account on the second host that runs the jobs, `<address>` is that host's address as the workstation
reaches it today (the same as the `second-host` alias of R26).

## Before you start (second host, read only)

```sh
loginctl show-user "$USER" -p Linger                # must say Linger=yes
cat "/sys/fs/cgroup/user.slice/user-$(id -u).slice/user@$(id -u).service/cgroup.controllers"
                                                    # must list both cpu and memory
python3 --version                                   # 3.12 or newer
systemctl --version | head -1                       # systemd 254 or newer
ls -l ~/.local/bin/uv                               # needed only for a consumer that has a uv.lock
```

If `cpu` or `memory` is missing from the second line, stop here: the job runner refuses every start on
such a host (exit 70), because the user's systemd would accept a limit and not apply it. Giving the user
manager those controllers is a root change on that host (a `Delegate=` drop-in for `user@.service`) and is
not part of this setup. pastore does not count a start refused this way against the job: the run ends
`executor-down`, the job runs on the workstation, and the host gets no new job for 15 min.

## 1. Workstation: a key of pastore's own

```sh
ssh-keygen -t ed25519 -N "" -C pastore-jobs -f ~/.ssh/pastore_jobs
cat ~/.ssh/pastore_jobs.pub
```

The key has no passphrase because pastore calls in batch mode; what limits it is step 3. Add this block to
`~/.ssh/config` (the alias is the value of `job_ssh` in step 5):

```
Host second-host-jobs
    HostName <address>
    User <user>
    IdentityFile ~/.ssh/pastore_jobs
    IdentitiesOnly yes
```

If the workstation knows that host's key under another name or an older address, add
`HostKeyAlias <that name>` to the block: pastore accepts no host key it does not know.

## 2. Second host: the program and the slice

The slice holds the limits of all jobs there together: 2 CPUs (`CPUQuota=200%`) and 8 GiB (`MemoryMax=8G`).
For another share, edit the two lines first, and give the same numbers in step 5: pastore does not compare
the two. Copy two files from this repo's `deploy/` folder to the second host by your usual means, then, there:

```sh
install -D -m 0755 pastore_job_host.py ~/.local/lib/pastore/pastore_job_host.py
install -D -m 0644 pastorejobs.slice ~/.config/systemd/user/pastorejobs.slice
systemctl --user daemon-reload
```

After any later edit, run the `daemon-reload` again: until then the old limits hold. The job runner checks the
slice at every start and refuses (exit 70) unless the user's systemd has loaded it from this file with a CPU
limit and a memory limit: systemd would otherwise make up a slice of that name with no limit at all. Check it
once by hand:

```sh
systemctl --user show pastorejobs.slice -p LoadState -p FragmentPath -p MemoryMax -p CPUQuotaPerSecUSec
# LoadState=loaded, FragmentPath=<the file above>, MemoryMax=8589934592, CPUQuotaPerSecUSec=2s (neither "infinity")
```

## 3. Second host: tie the key to the program

Append one line to `~/.ssh/authorized_keys`, with the public key printed in step 1 in place of
`ssh-ed25519 AAAA... pastore-jobs`:

```
restrict,command="/usr/bin/python3 -I /home/<user>/.local/lib/pastore/pastore_job_host.py" ssh-ed25519 AAAA... pastore-jobs
```

`command=` makes every login with this key run the program and nothing else, whatever the caller asked
for; the program reads the request from `SSH_ORIGINAL_COMMAND` and hands no word of it to a shell.
`restrict` turns off the terminal, every kind of forwarding and `~/.ssh/rc`. Optional: put
`from="<the workstation's address>",` in front to accept the key from the workstation only.

## 4. Workstation: check the restriction before pastore uses it

```sh
ssh second-host-jobs status          # one line: mem_available=<bytes>
ssh second-host-jobs id; echo $?     # "refused: start, status, stop, fetch or clean, then one run id" and 64
ssh second-host-jobs; echo $?        # the same refusal and 64: no shell
```

Then the forward. A refused forward does not end `ssh -N` by itself (the refusal comes only when
something uses the forwarded port), so this check opens the forward for 10 seconds, tries it once and ends:

```sh
timeout 10 ssh -N -L 9999:127.0.0.1:11434 second-host-jobs &
sleep 3; curl -sS -m 3 http://127.0.0.1:9999/api/version; echo "curl: $?"; wait
```

Restricted as it must be: `curl` gets no answer and a non-zero code (52 or 56), and ssh prints
`open failed: administratively prohibited`. If `curl` prints a version line and `curl: 0`, the key
forwards ports: the line of step 3 is missing or has no `restrict`; fix that before step 5. (If ssh says
port 9999 is in use, pick another local port in both lines.)

If the first call asks to confirm a host key, the alias names the host differently from the one already
known: answer by checking the key, never by turning the check off. pastore itself calls with
`StrictHostKeyChecking=yes` and fails, starting nothing, until the host key is known.

If `ssh second-host-jobs id` prints a user id, the key is not restricted (the line of step 3 is missing,
or another key was offered): fix that before step 5.

## 5. Workstation: give the host a share in policy.yaml

Add the three fields to the second host's entry under `hosts:` (all three or none), with the values of
the slice:

```yaml
  executor: {url: "...", ..., job_cpus: 2, job_mem_gib: 8, job_ssh: "second-host-jobs"}
```

The dispatcher reads the policy on its next tick; no restart. From then on a ready CPU job whose task does
not say `hosts: [workstation]` starts there first when it fits. A job's files are those of the last commit
of its consumer's folder, not the working folder.

## Uninstall

1. Workstation: remove `job_cpus`, `job_mem_gib` and `job_ssh` from the host's entry in `policy.yaml`.
   Nothing new starts there; a job already there runs to its end and is fetched. pastore no longer asks
   that host anything from then on, so a job whose last run was lost there waits for that run's time limit
   to pass before it starts again.
2. Workstation, once `pastore status` shows no run on that host:
   `ssh second-host-jobs status` must print the memory line only (no run left).
3. Second host: delete the line of step 3 from `~/.ssh/authorized_keys`, then
   `rm -r ~/.local/lib/pastore ~/.local/share/pastore-jobs ~/.config/systemd/user/pastorejobs.slice`
   and `systemctl --user daemon-reload`.
4. Workstation: remove the `Host second-host-jobs` block from `~/.ssh/config` and delete
   `~/.ssh/pastore_jobs` and `~/.ssh/pastore_jobs.pub`.

## What is on the second host while it is installed

| Path | What |
|---|---|
| `~/.local/lib/pastore/pastore_job_host.py` | The program the key runs |
| `~/.config/systemd/user/pastorejobs.slice` | The limits of all jobs together |
| `~/.local/share/pastore-jobs/runs/<run id>/` | One run: the commit's files (`src`), its result (`out`), its two logs; deleted once fetched |
| `~/.local/share/pastore-jobs/incoming/<run id>.<pid>/` | A start still being received; moved to `runs/` when whole, deleted when not |
| `~/.local/share/pastore-jobs/ended/<run id>` | An empty file per run id that was stopped or cleaned, so that a start of it arriving late starts nothing; deleted by a later `clean` once a week old |
| `~/.local/share/pastore-jobs/lock` | The lock the five commands take in turn |
| `~/.cache/uv` | uv's own cache, from which each run's dependencies are installed |
| `pastore-job-<run id>.service` (user, transient) | The running job; gone after `clean` |
