# Background Hosting Templates

`syncd` is the headless synchronization daemon for `insync-alt`. It manages accounts, directory mappings, filesystem watchers, and reconciliation loops, exposing a local JSON-RPC 2.0 over NDJSON IPC endpoint restricted to the current OS user.

## Default Paths & IPC Endpoints

| Platform | Data Dir (`state.db`, `credentials.enc`, `syncd.lock`) | Config Dir | IPC Endpoint |
| --- | --- | --- | --- |
| Windows | `%LOCALAPPDATA%\insync-alt` | `%APPDATA%\insync-alt` | `\\.\pipe\insync-alt-syncd-<user-sid>` |
| Linux | `$XDG_DATA_HOME/insync-alt` (fallback `~/.local/share/insync-alt`) | `$XDG_CONFIG_HOME/insync-alt` (fallback `~/.config/insync-alt`) | `$XDG_RUNTIME_DIR/insync-alt/syncd.sock` (fallback `/tmp/insync-alt-<uid>/syncd.sock`) |

Common flags: `--data-dir`, `--config-dir`, `--endpoint`, `--log-level` (`debug|info|warn|error`), `--log-file`, `--reconcile-interval`, `--debounce`, `--version`.

## Linux (`systemd --user`)

1. Copy the compiled `syncd` binary to `~/.local/bin/syncd` (chmod `+x`).
2. Install the user unit file:
   ```sh
   mkdir -p ~/.config/systemd/user
   cp deploy/linux/insync-alt-syncd.service ~/.config/systemd/user/
   systemctl --user daemon-reload
   systemctl --user enable --now insync-alt-syncd.service
   ```
3. Inspect status and logs:
   ```sh
   systemctl --user status insync-alt-syncd.service
   journalctl --user -u insync-alt-syncd.service -f
   ```
4. Uninstall:
   ```sh
   systemctl --user disable --now insync-alt-syncd.service
   rm ~/.config/systemd/user/insync-alt-syncd.service
   systemctl --user daemon-reload
   ```

To run headless without a Secret Service keyring, uncomment `LoadCredential=` or `LoadCredentialEncrypted=` in the unit file; `syncd` automatically reads `$CREDENTIALS_DIRECTORY/insync-alt-master-key`. For boot-time startup without an interactive login, run `loginctl enable-linger $USER`.

## Windows (Task Scheduler)

1. Place `syncd.exe` at `%LOCALAPPDATA%\insync-alt\bin\syncd.exe` (or pass `-BinaryPath`).
2. Register the user-logon task:
   ```powershell
   .\deploy\windows\install-task.ps1
   # Optional flags: -BinaryPath, -TaskName, -DataDir, -ConfigDir, -LogFile, -LogLevel
   ```
3. Start and check status:
   ```powershell
   Start-ScheduledTask -TaskName insync-alt-syncd
   Get-ScheduledTaskInfo -TaskName insync-alt-syncd
   ```
4. Uninstall:
   ```powershell
   .\deploy\windows\uninstall-task.ps1
   ```
