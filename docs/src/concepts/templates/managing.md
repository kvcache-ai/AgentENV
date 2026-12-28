# Manage Templates

This page provides the basic commands for managing a template.

## List templates

```bash
aenv template list        # alias: aenv template ls
aenv template list --output json
```

Displays all templates with their ID, name, build status, CPU, memory, disk
size, and last-updated timestamp. `--output` accepts `table` or `json`. It
defaults to `table` in an interactive terminal and `json` when output is piped
or redirected.

If you lose the output of a detached build, find its ID in the list and run
`aenv template watch <template-id>`. The list includes waiting, building,
and failed template attempts while the server retains them. Image-only builds
are excluded.

After a failure, correct the input and rerun the build with the same name.
Each attempt has its own ID, so you can still inspect the earlier error.
The name resolves to a runnable template only after publication, when the
successful attempt appears as `ready`.

## List template builds

List the complete build history for one template:

```bash
curl -H 'X-API-Key: test-key' \
  http://127.0.0.1:8000/templates/<template-id>
```

## Check a template alias

Check whether an alias exists and resolve it to a template ID:

```bash
curl -H 'X-API-Key: test-key' \
  http://127.0.0.1:8000/templates/aliases/<alias>
```

## Delete a template

```bash
aenv template delete <template-id-or-name>   # alias: aenv template rm
```

Once a delete starts, the template stops resolving and its name can be reused
right away. If the delete fails partway, run it again by ID to remove what is
left.
