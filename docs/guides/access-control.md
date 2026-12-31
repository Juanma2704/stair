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

## Members and grants <span class="ee">Enterprise</span>

In the [enterprise edition](/enterprise/), each person, group and key gets rights on exactly what
they need, down to one table or function. Postgres checks them on every query.

| Principal | Written as |
|---|---|
| A person | `user:<subject>` |
| An [API key](/guides/agent-apps) | `service:<name>` |
| A group | Its name |

A **member** of a project is `admin` or `member`. Admins manage members, grants and the document.
Two groups exist from the start: `readers` and `writers`. You can make more.

```sh
stair access member set user:abc123 member --group readers
stair access member set user:def456 admin

stair group create support
stair group add-member support user:abc123
stair access table set orders support reader
```

### Grant

| Grant on | Rights | Command |
|---|---|---|
| The whole project | `reader`, `writer`, `creator` | `stair access project set <principal> <right>` |
| A dataset | `reader`, `writer`, `creator` | `stair access dataset set <dataset> <principal> <right>` |
| One table | `reader`, `writer` | `stair access table set <table> <principal> <right>` |
| One function | `reader`, `writer` | `stair access function set <function> <principal> <right>` |

`writer` includes `reader`. `creator` is `writer` plus declaring new tables in that scope.

Put related tables in one [dataset](/database/tables#datasets), such as `sales`, to grant them
together.

To show each person their own rows, use a [function](/guides/functions) that takes the person as an
argument, and have your server pass the signed-in one.

### Over HTTP

| Route under `/v1/orgs/{org}` | Does |
|---|---|
| `GET /members`, `PUT` or `DELETE /members/{principal}` | Members |
| `GET /access`, `PUT` or `DELETE /access/org\|datasets\|tables\|functions/…/{principal}` | Grants |
| `GET /groups`, `PUT` or `DELETE /groups/{group}` | Groups |
| `PUT` or `DELETE /groups/{group}/members/{principal}` | Group members |
| `GET /settings`, `PUT /settings/key-limit`, `PUT /settings/mcp` | Key limit and hosted MCP |
| `GET /whoami` | Who you are here, your role and groups |

Removing a member also removes the API keys they own.

## Teams in the console <span class="ee">Enterprise</span>

An organization's team has four roles. The console shows each one these actions:

| In the console | Owner | Administrator | Developer | Read only |
|---|:-:|:-:|:-:|:-:|
| Invite and remove members | ✓ | ✓ | | |
| Change who is an owner | ✓ | | | |
| Create projects and manage tokens | ✓ | ✓ | | |
| Edit the project document | ✓ | ✓ | View | |
| Write rows | ✓ | ✓ | ✓ | |

## Next

- [API keys and tokens](/guides/api-keys)
- [Keys for apps and agents](/guides/agent-apps)
