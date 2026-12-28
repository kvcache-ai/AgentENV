import { Scroll, View, signal } from "nsh"
import { Button, Field, Label, box, c, row } from "./ui"
import { busy, host, loadResources, resources, rpc, session, switchTeam } from "./inventory"
import type { Row } from "./monitor"

const search = signal(""),
  selected = signal<Row | null>(null),
  creating = signal(false)
const slug = signal(""),
  name = signal(""),
  email = signal(""),
  keyName = signal("")
const cpu = signal(""),
  ram = signal(""),
  hours = signal("")
const secret = signal(""),
  problem = signal(""),
  notice = signal("")
const confirm = signal<{ message: string; action: object } | null>(null)
let version = 0

export function resetTeams() {
  version++
  selected.set(null)
  creating.set(false)
  confirm.set(null)
  secret.set("")
  problem.set("")
  notice.set("")
  for (const field of [search, slug, name, email, keyName, cpu, ram, hours]) field.set("")
}

async function inspect(id: string) {
  const data = await rpc<Row>({ Admin: { Team: id } })
  return data.rows[0]
}

function populate(data: Row) {
  selected.set(data)
  name.set(data.team.name)
  email.set(data.team.email)
  cpu.set(String(data.limits.maxVcpu))
  ram.set(String(data.limits.maxRamMb))
  hours.set(String(data.limits.maxLengthHours))
}

async function run(task: (ticket: number) => Promise<void>) {
  if (busy()) return
  const ticket = ++version
  busy.set(true)
  problem.set("")
  notice.set("")
  try {
    await task(ticket)
  } catch (err) {
    if (ticket === version) problem.set(String(err))
  } finally {
    busy.set(false)
  }
}

function manage(id: string) {
  void run(async (ticket) => {
    const data = await inspect(id)
    if (ticket === version) populate(data)
  })
}

function save(action: object, message: string) {
  void run(async (ticket) => {
    const result = await rpc<Row>({ Admin: action })
    if (ticket !== version) return
    confirm.set(null)
    notice.set(result.notice || message)
    if (result.rows[0]?.key) {
      secret.set(result.rows[0].key)
      keyName.set("")
    }
    void loadResources()
    const id = result.created_id || selected()?.team.id
    creating.set(false)
    const data = await inspect(id)
    if (ticket !== version) return
    if (result.created_id) populate(data)
    else {
      selected.set(data)
      if ("UpdateTeam" in action) {
        name.set(data.team.name)
        email.set(data.team.email)
      }
      if ("Limits" in action) {
        cpu.set(String(data.limits.maxVcpu))
        ram.set(String(data.limits.maxRamMb))
        hours.set(String(data.limits.maxLengthHours))
      }
    }
  })
}

function saveLimits() {
  const limits = selected()?.limits
  const patch: Row = { id: selected()?.team.id }
  for (const [field, value, old] of [
    ["cpu", cpu(), limits.maxVcpu],
    ["ram", ram(), limits.maxRamMb],
    ["hours", hours(), limits.maxLengthHours],
  ] as const) {
    if (!/^\d+$/.test(value.trim()) || !Number.isSafeInteger(Number(value))) {
      problem.set("Enter whole numbers of zero or more for all limits")
      return
    }
    if (Number(value) !== old) patch[field] = Number(value)
  }
  if (Object.keys(patch).length > 1) save({ Limits: patch }, "Quotas saved")
}

function Directory() {
  const matches = () =>
    resources().filter((t) =>
      [t.name, t.email, t.id].some((v) => v?.toLowerCase().includes(search().toLowerCase())),
    )
  return (
    <View class="flex-1 gap-3">
      <View class={row + "gap-3"}>
        <Label value="Teams" size={24} bold flex />
        <Button
          title="Create team"
          primary
          disabled={busy()}
          act={() => {
            resetTeams()
            creating.set(true)
          }}
        />
      </View>
      <Field title="Find by name, email or team ID" state={search} />
      <Label value="Switching teams closes open terminals and clears your workspace selection." color="dim" />
      <Scroll class="flex-1">
        {matches().map((t) => (
          <View style={box()} class={row + "mb-2 gap-3 px-4 py-3"}>
            <View class="flex-1 gap-1">
              <Label value={t.name + "  ·  #" + t.id} size={15} bold />
              <Label value={t.email || "No contact email"} color="dim" />
            </View>
            <Label
              value={t.isBanned ? "Banned" : t.isAdmin ? "Administrator" : "Standard"}
              color={t.isBanned ? "red" : t.isAdmin ? "lilac" : "dim"}
            />
            <Button title="Manage" label={"Manage " + t.name} act={() => manage(t.id)} disabled={busy()} />
            <Button
              title={session().teamID === t.id ? "Active" : "Switch"}
              label={"Switch to " + t.name}
              disabled={busy() || session().teamID === t.id || t.isBanned}
              act={() =>
                switchTeam(t.id)
                  .then(resetTeams)
                  .catch((err) => problem.set(String(err)))
              }
            />
          </View>
        ))}
        {!matches().length && <Label value="No teams to show" color="dim" />}
      </Scroll>
    </View>
  )
}

function Settings() {
  const team = () => selected()?.team
  const id = () => team()?.id
  const role = () => (team()?.isAdmin ? "Remove admin access" : "Grant admin access")
  return (
    <View class="flex-1 gap-3">
      <View class={row + "gap-3"}>
        <Button title="All teams" icon="back" disabled={busy()} act={resetTeams} />
        <Label value={creating() ? "Create team" : team()?.slug + "  ·  #" + id()} bold size={21} flex />
        {!creating() && id() !== "1" && (
          <Button
            title={role()}
            disabled={busy() || team()?.isBanned}
            act={() =>
              confirm.set({
                message: role() + " for every key of " + team().slug + "?",
                action: { SetAdmin: [id(), !team().isAdmin] },
              })
            }
          />
        )}
      </View>
      <Scroll class="flex-1">
        <View class="p-4 gap-3 mb-3" style={box()}>
          <Label bold size={16} value="Team details" />
          {creating() && <Field title="Permanent slug" state={slug} />}
          <Field title="Team name" state={name} />
          <Field title="Contact email (optional)" state={email} />
          <View class={row + "justify-end"}>
            <Button
              title={creating() ? "Create" : "Save details"}
              primary
              disabled={busy() || !name().trim() || (creating() && !slug().trim())}
              act={() => {
                const fields = { name: name().trim(), email: email().trim() }
                if (creating()) save({ CreateTeam: { slug: slug().trim(), ...fields } }, "Team created")
                else save({ UpdateTeam: { id: id(), ...fields } }, "Team details saved")
              }}
            />
          </View>
        </View>
        {!creating() && (
          <>
            <View class="p-4 gap-3 mb-3" style={box()}>
              <Label bold size={16} value="Sandbox quotas" />
              <Label
                value="Limits apply to each sandbox. Set a value to 0 to remove that limit."
                color="dim"
              />
              <View class={row + "gap-3"}>
                <View class="flex-1">
                  <Field title="vCPUs" state={cpu} />
                </View>
                <View class="flex-1">
                  <Field title="RAM (MB)" state={ram} />
                </View>
                <View class="flex-1">
                  <Field title="Lifetime (hours)" state={hours} />
                </View>
              </View>
              <View class={row + "justify-end"}>
                <Button title="Save quotas" disabled={busy()} act={saveLimits} />
              </View>
            </View>
            <View class="p-4 gap-3" style={box()}>
              <Label bold size={16} value="API keys" />
              <View class={row + "gap-3 items-end"}>
                <View class="flex-1">
                  <Field title="Key name" state={keyName} />
                </View>
                <Button
                  title="Create key"
                  disabled={busy() || !keyName().trim()}
                  act={() => save({ CreateKey: [id(), keyName().trim()] }, "Key created")}
                />
              </View>
              {selected()?.keys.map((k: Row) => (
                <View class={row + "gap-3 py-2"} style={{ borderTopWidth: 1, borderColor: c("line") }}>
                  <Label bold value={k.name} flex />
                  <Label color="dim" value={k.mask.maskedValuePrefix + "••••" + k.mask.maskedValueSuffix} />
                  <Button
                    title="Revoke"
                    label={"Revoke " + k.name}
                    tone="red"
                    disabled={busy()}
                    act={() =>
                      confirm.set({
                        message: "Permanently revoke " + k.name + " for " + team().slug + "?",
                        action: { RevokeKey: [id(), k.id] },
                      })
                    }
                  />
                </View>
              ))}
            </View>
          </>
        )}
      </Scroll>
    </View>
  )
}

export function Teams() {
  return (
    <View class="flex-1 gap-2">
      {selected() || creating() ? <Settings /> : <Directory />}
      {!!notice() && <Label value={notice()} color="green" />}
      {!!problem() && <Label value={problem()} color="red" />}
      {(!!secret() || !!confirm()) && (
        <View class="absolute inset-0 items-center justify-center" style={{ backgroundColor: "#08091199" }}>
          <View role="dialog" class="gap-4 p-5 w-[500px]" style={box()}>
            {secret() ? (
              <>
                <Label value="Save this key now. You can only see it once." size={16} bold />
                <View selectable>
                  <Label value={secret()} />
                </View>
                <View class={row + "gap-3 justify-end"}>
                  <Button title="Done" act={() => secret.set("")} />
                  <Button
                    title="Copy key"
                    primary
                    act={async () =>
                      notice.set((await host.aenvCopy(secret())) ? "Key copied" : "Copy unavailable")
                    }
                  />
                </View>
                <Label value={notice()} color="dim" />
              </>
            ) : (
              <>
                <Label value={confirm()?.message || ""} bold />
                {!!problem() && <Label value={problem()} color="red" />}
                <View class={row + "gap-3 justify-end"}>
                  <Button title="Cancel" disabled={busy()} act={() => confirm.set(null)} />
                  <Button
                    title="Confirm"
                    primary
                    disabled={busy()}
                    act={() => save(confirm()!.action, "Team access updated")}
                  />
                </View>
              </>
            )}
          </View>
        </View>
      )}
    </View>
  )
}
