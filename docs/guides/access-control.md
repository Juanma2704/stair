# Access control

Who can do what in a project. Every check happens in Stair, on every request.

## Roles

A [service token](/guides/api-keys#service-tokens) has one role. Superadmins are the names listed in
`STAIR_SUPERADMINS`.

| Action | Reader | Writer | Admin | Superadmin |
|---|:-:|:-:|:-:|:-:|
| Read rows, run `SELECT`, call read-only functions | ✓ | ✓ | ✓ | ✓ |
| Write rows, call functions that write | | ✓ | ✓ | ✓ |
| Read the project document, logs, schedules and runs | | ✓ | ✓ | ✓ |
| Plan and apply, retire, purge, see state and usage | | | ✓ | ✓ |
| Manage tokens and deploy keys | | | ✓ | ✓ |
| Delete the project | | | ✓ | ✓ |
| Destroy a project, list every project | | | | ✓ |

Some log entries (`read`, `write`, `refused`) need admin.

## Next

- [API keys and tokens](/guides/api-keys)
