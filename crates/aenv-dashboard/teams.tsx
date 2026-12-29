import { List, Scroll, Text, View, computed, signal, windowSize } from "nsh"
import { Button, Field, Icon, InlineInput, Label, Search, box, c, row } from "./ui"
import { busy, host, loadResources, resources, rpc, session, switchTeam } from "./inventory"
import type { Row } from "./monitor"

const search = signal(""),
  selected = signal<Row | null>(null)
const team = () => selected()?.team
const narrow = () => windowSize().width < 800
const secret = signal(""),
  problem = signal(""),
  notice = signal("")
const editor = signal<{
  title: string
  hint?: string
  inline?: "name" | "details" | "quotas"
  fields?: [string, ReturnType<typeof signal<string>>][]
  submit: string
  save: () => void
} | null>(null)
let version = 0

export const inlineTeamEdit = () => editor()?.inline
export const teamDialog = () => (!!editor() && !inlineTeamEdit()) || !!secret()
function saveTeamEdit() {
  if (!busy()) editor()?.save()
}
export function cancelTeamEdit() {
  if (!busy() && !secret()) {
    editor.set(null)
    problem.set("")
  }
}

export function resetTeams() {
  version++
  selected.set(null)
  editor.set(null)
  secret.set("")
  problem.set("")
  notice.set("")
  search.set("")
}

async function inspect(id: string, ticket: number) {
  const { rows } = await rpc<Row>({ Admin: { Team: id } })
  if (ticket === version) selected.set(rows[0])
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

function save(action: object, message: string) {
  void run(async (ticket) => {
    const result = await rpc<Row>({ Admin: action })
    if (ticket !== version) return
    editor.set(null)
    notice.set(result.notice || message)
    if (result.rows[0]?.key) secret.set(result.rows[0].key)
    void loadResources()
    await inspect(result.created_id || team().id, ticket)
  })
}

function editDetails(t?: Row, nameOnly = false) {
  const slug = signal(""),
    name = signal<string>(t?.name || ""),
    email = signal<string>(t?.email || "")
  const fields: [string, typeof name][] = [
    ["Team name", name],
    ["Contact email (optional)", email],
  ]
  if (!t) fields.unshift(["Permanent slug", slug])
  editor.set({
    inline: nameOnly ? "name" : t ? "details" : undefined,
    title: t ? "Edit team details" : "Create team",
    fields,
    submit: t ? "Save details" : "Create",
    save: () => {
      if (!name().trim() || (!t && !slug().trim())) return problem.set("Complete the required fields")
      const values = { name: name().trim(), email: email().trim() }
      if (t) save({ UpdateTeam: { id: t.id, ...values } }, "Team details saved")
      else save({ CreateTeam: { slug: slug().trim(), ...values } }, "Team created")
    },
  })
}

function editLimits() {
  const { team, limits } = selected()!
  const values = { cpu: limits.maxVcpu, ram: limits.maxRamMb, hours: limits.maxLengthHours }
  const fields = [
    ["cpu", "vCPUs", signal(String(values.cpu))],
    ["ram", "RAM (MB)", signal(String(values.ram))],
    ["hours", "Lifetime (hours)", signal(String(values.hours))],
  ] as const
  editor.set({
    inline: "quotas",
    title: "Edit sandbox quotas",
    hint: "Limits apply to each sandbox. Enter 0 for unlimited.",
    fields: fields.map(([, label, input]) => [label, input]),
    submit: "Save quotas",
    save: () => {
      const patch: Row = {}
      for (const [field, , input] of fields) {
        const value = input().trim()
        if (!/^\d+$/.test(value) || !Number.isSafeInteger(Number(value)))
          return problem.set("Enter whole numbers of zero or more for all limits")
        if (Number(value) !== values[field]) patch[field] = Number(value)
      }
      if (!Object.keys(patch).length) return cancelTeamEdit()
      save({ Limits: { id: team.id, ...patch } }, "Quotas saved")
    },
  })
}

function createKey() {
  const keyName = signal("")
  editor.set({
    title: "Create API key",
    hint: "This key will have the permissions of " + team().name + ".",
    fields: [["Key name", keyName]],
    submit: "Create key",
    save: () => {
      if (!keyName().trim()) return problem.set("Enter a key name")
      save({ CreateKey: [team().id, keyName().trim()] }, "Key created")
    },
  })
}

function access() {
  const t = team()
  const action = t.isAdmin ? "Remove admin access" : "Grant admin access"
  editor.set({
    title: action + " for " + t.name + "?",
    hint: t.isAdmin
      ? "All keys for this team will lose cluster administration rights."
      : "All keys for this team will be able to manage every team and cluster resource.",
    submit: action,
    save: () => save({ SetAdmin: [t.id, !t.isAdmin] }, "Team access updated"),
  })
}

function Avatar(p: { name: string; large?: boolean }) {
  return (
    <View
      class="items-center justify-center"
      style={{
        width: p.large ? 52 : 34,
        height: p.large ? 52 : 34,
        backgroundColor: c("active"),
        borderRadius: p.large ? 12 : 8,
      }}
    >
      <Label
        value={Array.from(p.name.trim())[0]?.toUpperCase() || "#"}
        size={p.large ? 23 : 15}
        bold
        color="accent"
      />
    </View>
  )
}

function Role(p: { team: Row }) {
  return (
    <View class="px-2 py-1 rounded-md" style={{ backgroundColor: c(p.team.isAdmin ? "active" : "tab") }}>
      <Label
        size={12}
        value={p.team.isBanned ? "Banned" : p.team.isAdmin ? "Admin" : "Standard"}
        color={p.team.isBanned ? "red" : p.team.isAdmin ? "accent" : "text"}
      />
    </View>
  )
}

function Switch(p: { team: Row; compact?: boolean }) {
  return (
    <>
      {" "}
      {session().teamID === p.team.id ? (
        <Label value={p.compact ? "Active" : "Active workspace"} color="green" bold />
      ) : (
        <Button
          title={p.compact ? "Switch" : "Switch workspace"}
          icon="switch"
          small={p.compact}
          plain={p.compact}
          label={"Switch to " + p.team.name}
          disabled={busy() || !!editor() || p.team.isBanned}
          hint="Switching closes terminals and clears selections"
          act={() =>
            switchTeam(p.team.id)
              .then(resetTeams)
              .catch((err) => problem.set(String(err)))
          }
        />
      )}
    </>
  )
}

function Directory() {
  const matches = computed(() => {
    const query = search().trim().toLowerCase()
    return resources().filter((t) =>
      [t.name, t.email, "#" + t.id].some((v) => v.toLowerCase().includes(query)),
    )
  })
  return (
    <View class="flex-1 gap-4">
      <View class={row + "gap-3"}>
        <Label value="Teams" size={24} bold flex />
        <Button
          title="Create team"
          primary
          icon="add"
          disabled={busy() || !!editor()}
          act={() => editDetails()}
        />
      </View>
      <View class={row + "gap-3"}>
        <Search state={search} placeholder="Search name, email or ID" />
        <Label value={matches().length + " shown"} color="dim" />
      </View>
      <View
        class="flex-1 overflow-hidden"
        style={{ ...box(), maxHeight: 42 + 68 * Math.max(1, matches().length) }}
      >
        <View class={row + "h-10 px-4 gap-3"} style={{ backgroundColor: c("head") }}>
          <View class="flex-1">
            <Label value="Team" color="dim" />
          </View>
          {!narrow() && (
            <View class="flex-1">
              <Label value="Contact" color="dim" />
            </View>
          )}
          <View class="w-[90px]">
            <Label value="Access" color="dim" />
          </View>
          <View class="w-[80px]" />
          {!narrow() && (
            <View class="w-[100px] items-center">
              <Label value="Workspace" color="dim" />
            </View>
          )}
        </View>
        <List
          class="flex-1"
          each={matches()}
          keyExtractor={(t) => t.id}
          estimatedItemSize={68}
          empty={
            <View class="p-5">
              <Label value="No matching teams" color="dim" />
            </View>
          }
        >
          {(item) => (
            <View
              class={row + "h-[68px] px-4 gap-3 border-t"}
              style={{ borderColor: c("line") }}
              hoverStyle={{ backgroundColor: c("hover") }}
            >
              <View class={row + "flex-1 gap-3"}>
                {!narrow() && <Avatar name={item().name} />}
                <View class="flex-1 gap-1">
                  <Label value={item().name} bold size={14} />
                  <Label
                    value={"#" + item().id + (narrow() && session().teamID === item().id ? " · Active" : "")}
                    color="dim"
                    size={12}
                  />
                </View>
              </View>
              {!narrow() && (
                <View class="flex-1">
                  <Label value={item().email || "—"} color="dim" />
                </View>
              )}
              <View class="w-[90px] items-start">
                <Role team={item()} />
              </View>
              <View class="w-[80px] items-end">
                <Button
                  title="Manage"
                  label={"Manage " + item().name}
                  act={() => run((ticket) => inspect(item().id, ticket))}
                  disabled={busy() || !!editor()}
                />
              </View>
              {!narrow() && (
                <View class="w-[100px] items-center">
                  <Switch team={item()} compact />
                </View>
              )}
            </View>
          )}
        </List>
      </View>
      <Label
        value="Switching workspaces closes open terminals and clears selections. You keep admin access."
        color="dim"
      />
    </View>
  )
}

function TeamInput(p: { index: number; size: number }) {
  const field = () => editor()!.fields![p.index]
  return (
    <InlineInput
      title={field()[0]}
      state={field()[1]}
      size={p.size}
      autoFocus={p.index === 0}
      submit={saveTeamEdit}
    />
  )
}

function SaveButtons() {
  return (
    <>
      <Button title={editor()?.submit || ""} icon="check" only primary disabled={busy()} act={saveTeamEdit} />
      <Button title="Cancel" icon="close" only plain disabled={busy()} act={cancelTeamEdit} />
    </>
  )
}

function Quota(p: { index: number; title: string; icon: string; amount: number; unit: string }) {
  return (
    <View class="flex-1 gap-2">
      <View class={row + "gap-2"}>
        <Icon name={p.icon} tone="accent" />
        <Label value={p.title} color="dim" />
      </View>
      {inlineTeamEdit() === "quotas" ? (
        <View class={row + "gap-1"}>
          <TeamInput index={p.index} size={narrow() ? 17 : 21} />
          <Label value={["vCPUs", "MB", "hours"][p.index]} color="dim" />
        </View>
      ) : (
        <View class="flex-row items-baseline gap-1">
          <Label size={narrow() ? 17 : 23} bold value={p.amount ? String(p.amount) : "Unlimited"} />
          {!!p.amount && <Label color="dim" size={14} value={p.unit} />}
        </View>
      )}
    </View>
  )
}

function Quotas() {
  const limits = () => selected()!.limits
  const memory = () => limits().maxRamMb
  const gib = () => memory() % 1024 === 0
  return (
    <View class="p-5 gap-5" style={box()}>
      <View class={row + "gap-2"}>
        <View class="flex-1 gap-1">
          <Label value="Sandbox quotas" size={16} bold />
          <Label
            value={inlineTeamEdit() === "quotas" ? "Enter 0 for unlimited" : "Maximum resources per sandbox"}
            color="dim"
          />
        </View>
        {inlineTeamEdit() === "quotas" ? (
          <SaveButtons />
        ) : (
          <Button title="Edit quotas" icon="pencil" act={editLimits} disabled={busy() || !!editor()} />
        )}
      </View>
      <View class="flex-row gap-4">
        <Quota
          index={0}
          title="CPU"
          icon="cpu"
          amount={limits().maxVcpu}
          unit={limits().maxVcpu === 1 ? "vCPU" : "vCPUs"}
        />
        <View style={{ width: 1, backgroundColor: c("line") }} />
        <Quota
          index={1}
          title="Memory"
          icon="memory"
          amount={gib() ? memory() / 1024 : memory()}
          unit={gib() ? "GiB" : "MB"}
        />
        <View style={{ width: 1, backgroundColor: c("line") }} />
        <Quota
          index={2}
          title="Lifetime"
          icon="clock"
          amount={limits().maxLengthHours}
          unit={limits().maxLengthHours === 1 ? "hour" : "hours"}
        />
      </View>
    </View>
  )
}

function Keys() {
  const keys = () => selected()?.keys || []
  return (
    <View style={box()} class="overflow-hidden">
      <View class={row + "p-5 gap-3"}>
        <Label value="API keys" size={16} bold />
        <View class="rounded-md px-2 py-1" style={{ backgroundColor: c("tab") }}>
          <Label value={String(keys().length)} size={12} />
        </View>
        <View class="flex-1" />
        <Button title="Create key" icon="add" primary disabled={busy() || !!editor()} act={createKey} />
      </View>
      {keys().length ? (
        <View
          class={row + "px-5 gap-3 h-9 border-t"}
          style={{ borderColor: c("line"), backgroundColor: c("head") }}
        >
          <View class="flex-1">
            <Label value="Name" color="dim" size={12} />
          </View>
          <View class="flex-1">
            <Label value="Masked key" color="dim" size={12} />
          </View>
          <View class="w-[70px]" />
        </View>
      ) : (
        <View class="px-5 pb-5">
          <Label value="No API keys yet" color="dim" />
        </View>
      )}
      {keys().map((k: Row) => (
        <View class={row + "px-5 py-3 gap-3 border-t"} style={{ borderColor: c("line") }}>
          <View class={row + "flex-1 gap-3"}>
            <Icon name="key" />
            <Label value={k.name} />
          </View>
          <View class="flex-1">
            <Label color="dim" value={k.mask.maskedValuePrefix + "••••" + k.mask.maskedValueSuffix} />
          </View>
          <View class="w-[70px] items-end">
            <Button
              title="Revoke"
              plain
              small
              label={"Revoke " + k.name}
              disabled={busy() || !!editor()}
              act={() =>
                editor.set({
                  title: "Revoke " + k.name + "?",
                  hint: "Applications using this key for " + team().name + " will lose access.",
                  submit: "Revoke key",
                  save: () => save({ RevokeKey: [team().id, k.id] }, "Key revoked"),
                })
              }
            />
          </View>
        </View>
      ))}
    </View>
  )
}

function Profile() {
  const details = () => inlineTeamEdit() === "details"
  const editingName = () => inlineTeamEdit() === "name" || details()
  return (
    <Scroll class="flex-1">
      <View class="gap-5 pb-5">
        <View class={narrow() ? "gap-3" : row + "gap-4"}>
          <View class={row + "gap-4 flex-1"}>
            <Avatar name={team().name} large />
            <View class="gap-1 flex-1">
              <View class={row + "gap-3"}>
                {editingName() ? (
                  <TeamInput index={0} size={24} />
                ) : (
                  <View
                    role="button"
                    accessibilityLabel="Rename team"
                    onPress={() => {
                      if (!busy() && !editor()) editDetails(team(), true)
                    }}
                    style={{ cursor: "pointer", flexShrink: 1 }}
                  >
                    <Label value={team().name} size={24} bold />
                  </View>
                )}
                <Role team={team()} />
              </View>
              <View class={row + "gap-2"}>
                <Label value={team().slug + " · #" + team().id + "   /"} color="dim" />
                {details() ? (
                  <TeamInput index={1} size={13} />
                ) : (
                  <Label value={team().email || "No contact email"} color="dim" />
                )}
              </View>
            </View>
          </View>
          <View class={row + "gap-2"}>
            {editingName() ? (
              <SaveButtons />
            ) : (
              <Button
                title="Edit details"
                plain
                icon="pencil"
                act={() => editDetails(team())}
                disabled={busy() || !!editor()}
              />
            )}
            <Switch team={team()} />
          </View>
        </View>
        {!!inlineTeamEdit() && !!problem() && <Label value={problem()} color="red" />}
        <Quotas />
        <Keys />
        <View class={row + "gap-3 px-1"}>
          <Icon name="shield" size={21} />
          <View class="flex-1 gap-1">
            <Label value="Cluster access" bold size={14} />
            <Label
              value={
                team().isBanned
                  ? "This team is banned."
                  : team().isAdmin
                    ? "This team can manage all teams and cluster resources."
                    : "This team can manage its own resources only."
              }
              color="dim"
            />
          </View>
          {team().id !== "1" && (
            <Button title="Manage access" disabled={busy() || !!editor() || team().isBanned} act={access} />
          )}
        </View>
      </View>
    </Scroll>
  )
}

export function Teams() {
  return (
    <View class="flex-1 gap-4" style={{ width: "100%", maxWidth: 1080, alignSelf: "center" }}>
      {selected() ? (
        <>
          <View class={row + "gap-2"}>
            <Button
              title="All teams"
              icon="back"
              plain
              small
              disabled={busy() || !!editor()}
              act={resetTeams}
            />
            <View class="flex-1" />
            <Label value={"Active workspace · " + session().slug} color="accent" />
          </View>
          <Profile />
        </>
      ) : (
        <Directory />
      )}
      {!editor() && !secret() && !!notice() && <Label value={notice()} color="green" />}
      {!editor() && !secret() && !!problem() && <Label value={problem()} color="red" />}
    </View>
  )
}

export function TeamDialog() {
  return (
    <View class="absolute inset-0 items-center justify-center" style={{ backgroundColor: "#08091199" }}>
      <View
        role="dialog"
        class="gap-4 p-5"
        style={{ ...box(), width: Math.min(440, windowSize().width - 24) }}
      >
        {secret() ? (
          <>
            <Label value="Save this key now. You can only see it once." size={16} bold />
            <View selectable>
              <Text style={{ color: c("text"), fontSize: 14 }}>{secret()}</Text>
            </View>
            <View class={row + "gap-3 justify-end"}>
              <Button title="Done" act={() => secret.set("")} />
              <Button
                title="Copy key"
                icon="copy"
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
            <Text style={{ fontSize: 18, fontWeight: "600", color: c("text") }}>{editor()?.title}</Text>
            {!!editor()?.hint && <Text style={{ color: c("dim"), fontSize: 14 }}>{editor()?.hint}</Text>}
            {editor()?.fields?.map(([label, input]) => (
              <Field title={label} state={input} />
            ))}
            <View class={row + "gap-3 justify-end"}>
              <Button title="Cancel" disabled={busy()} act={cancelTeamEdit} />
              <Button title={editor()?.submit || ""} primary disabled={busy()} act={saveTeamEdit} />
            </View>
          </>
        )}
        {!!problem() && <Text style={{ color: c("red"), fontSize: 13 }}>{problem()}</Text>}
      </View>
    </View>
  )
}
