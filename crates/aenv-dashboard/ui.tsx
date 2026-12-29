import { Input, Menu, MenuItem, MenuSeparator } from "nsh/base"
import { View, Text, Image, computed, signal } from "nsh"
import { icons, brandIcon } from "./icons"
import {
  editError,
  editValue,
  cancelEdit,
  snapshotID,
  snapshotName,
  saveSnapshot,
  saveGuestEdit,
  busy,
  execute,
  feedback,
  guests,
  launch,
  light,
  openPage,
  openById,
  working,
} from "./inventory"
export const palette = computed(() =>
  light()
    ? {
        bg: "#f8f9fb",
        panel: "#ffffff",
        side: "#ffffff",
        line: "#e2e4ea",
        hover: "#f4f5f8",
        text: "#20222c",
        dim: "#606474",
        accent: "#5145bd",
        active: "#ebeafe",
        tab: "#e9eaf0",
        head: "#f7f8fa",
        green: "#10724f",
        amber: "#8b550c",
        blue: "#155db0",
        lilac: "#6944b5",
        red: "#b62f40",
        running: "#e4f6ee",
        paused: "#fff2de",
      }
    : {
        bg: "#121316",
        panel: "#1a1b20",
        side: "#16171b",
        line: "#303138",
        hover: "#24262d",
        text: "#e9eaf0",
        dim: "#a7a9b5",
        accent: "#aeafff",
        active: "#2a2a45",
        tab: "#34353d",
        head: "#1f2026",
        green: "#70d6a6",
        amber: "#ebbc78",
        blue: "#82b6eb",
        lilac: "#b2a3eb",
        red: "#ff948f",
        running: "#1c352d",
        paused: "#362d20",
      },
)
export type Tone = keyof ReturnType<typeof palette>
export const c = (tone: Tone) => palette()[tone]
export const row = "flex-row items-center "
export const box = () => ({
  backgroundColor: c("panel"),
  borderColor: c("line"),
  borderWidth: 1,
  borderRadius: 8,
})
export const fill = "#5754ce"
export function Label(p: {
  value: string
  color?: Tone
  size?: number
  bold?: boolean
  white?: boolean
  flex?: boolean
}) {
  return (
    <Text
      style={{
        fontFamily: "Inter",
        fontWeight: p.bold ? "600" : "400",
        fontSize: p.size || 13,
        color: p.white ? "#ffffff" : c(p.color || "text"),
        numberOfLines: 1,
        flexShrink: 1,
        flexGrow: p.flex ? 1 : 0,
      }}
    >
      {p.value}
    </Text>
  )
}
export function Icon(p: { name: string; tone?: Tone; size?: number; white?: boolean }) {
  const src = () =>
    '<svg xmlns="http://www.w3.org/2000/svg" width="24" height="24" viewBox="0 0 24 24"><path fill="none" stroke="' +
    (p.white ? "#ffffff" : c(p.tone || "dim")) +
    '" stroke-width="' +
    (p.name === "more" ? 4 : 1.75) +
    '" stroke-linecap="round" stroke-linejoin="round" d="' +
    icons[p.name] +
    '"/></svg>'
  return (
    <Image
      fadeDuration={0}
      src={
        p.name === "brand"
          ? brandIcon(c(p.tone || "accent"))
          : "data:image/svg+xml," + encodeURIComponent(src())
      }
      style={{ width: p.size || 16, height: p.size || 16 }}
    />
  )
}
export type Click = () => unknown
export function Button(p: {
  title: string
  icon?: string
  act: Click
  primary?: boolean
  tone?: Tone
  plain?: boolean
  only?: boolean
  small?: boolean
  hint?: string
  disabled?: boolean
  label?: string
}) {
  return (
    <View
      role="button"
      accessibilityLabel={p.label || p.title}
      accessibilityDescription={p.hint}
      accessibilityState={{ disabled: !!p.disabled }}
      focusable={!p.disabled}
      tooltip={p.hint || p.only ? <Hint text={p.hint || p.title} /> : undefined}
      onPress={() => {
        if (!p.disabled) p.act()
      }}
      class={row + "justify-center gap-2 rounded-md"}
      style={{
        cursor: p.disabled ? "default" : "pointer",
        opacity: p.disabled ? 0.58 : 1,
        height: p.small ? 28 : 34,
        paddingHorizontal: p.only ? 6 : p.small ? 9 : 12,
        backgroundColor: p.primary ? fill : p.plain ? "transparent" : c("head"),
        borderColor: c("line"),
        borderWidth: p.primary || p.plain ? 0 : 1,
      }}
      hoverStyle={
        p.disabled
          ? {}
          : {
              backgroundColor: p.primary ? (light() ? "#463fb7" : "#6864df") : c("active"),
              borderColor: c("accent"),
            }
      }
      focusVisibleStyle={{ borderColor: c("accent"), backgroundColor: p.primary ? "#453fb7" : c("active") }}
      activeStyle={p.disabled ? {} : { backgroundColor: p.primary ? "#3935a2" : c("tab") }}
    >
      {p.icon && <Icon name={p.icon} tone={p.tone} white={p.primary} />}
      {!p.only && (
        <Label value={p.title} white={p.primary} color={p.tone} size={p.small ? 12 : 14} bold={p.primary} />
      )}
    </View>
  )
}

export function Hint(p: { text: string }) {
  return (
    <View class="px-3 py-2 rounded-md" style={{ ...box(), backgroundColor: c("head") }}>
      <Label value={p.text} size={12} />
    </View>
  )
}
export function Launch(p: { id: string; name: string; primary?: boolean; quick?: boolean }) {
  const starting = () => working()?.action === "Start" && working()?.id === p.id
  return (
    <Button
      title={starting() ? "Launching…" : p.quick ? "Launch " + p.name : "Launch"}
      primary={p.primary}
      icon={starting() ? "clock" : "play"}
      disabled={busy()}
      hint={starting() ? "Waiting for AENV" : "Start a sandbox from " + p.name + " · 5 min timeout"}
      act={() =>
        launch(p.id).catch(() => {
          /* The shared notice shows the server error. */
        })
      }
    />
  )
}
export function SandboxActions(p: { id: string; state: string; compact?: boolean; snapshot: () => void }) {
  const current = () => (working()?.id === p.id ? working()?.action : "")
  const paused = () => p.state === "paused"
  const toggle = () => (paused() ? "Resume" : "Pause")
  return (
    <>
      {p.state === "running" && snapshotID() !== p.id && (
        <Button
          title={current() === "Capture" ? "Saving…" : "Snapshot"}
          label={p.compact ? "Snapshot " + p.id : undefined}
          hint={"Create a snapshot of " + p.id}
          icon={current() === "Capture" ? "clock" : "snap"}
          tone="blue"
          only={p.compact}
          disabled={busy()}
          act={p.snapshot}
        />
      )}
      {(p.state === "running" || paused()) && (
        <Button
          title={current() === toggle() ? (paused() ? "Resuming…" : "Pausing…") : toggle()}
          label={p.compact && !paused() ? "Pause " + p.id : undefined}
          hint={toggle() + " " + p.id + (paused() ? " · 5 min timeout" : "")}
          icon={current() === toggle() ? "clock" : paused() ? "play" : "pause"}
          tone={paused() ? "green" : "amber"}
          only={p.compact && !paused()}
          disabled={busy()}
          act={() => execute([{ id: p.id, request: { [toggle()]: p.id } }])}
        />
      )}
    </>
  )
}
export function Feedback() {
  const pending = () => feedback()?.kind === "pending"
  const failed = () => feedback()?.kind === "failure"
  const tone = () => (failed() ? "red" : pending() ? "accent" : "green")
  const sandbox = () => feedback()?.sandbox
  const available = () => guests().some((g) => g.sandboxID === sandbox())
  return (
    <View
      accessibilityLiveRegion={failed() ? "assertive" : "polite"}
      class={row + "absolute bottom-3 right-6 gap-3 px-3 py-2"}
      style={{ ...box(), borderColor: c(tone()), maxWidth: "90%" }}
    >
      <Icon name={failed() ? "info" : pending() ? "clock" : "check"} tone={tone()} size={18} />
      <View selectable style={{ flexShrink: 1 }}>
        <Text style={{ fontFamily: "Inter", fontSize: 14, color: c("text") }}>{feedback()?.text || ""}</Text>
      </View>
      {!!sandbox() && (
        <Button
          title="Open workspace"
          small
          primary
          hint={"Inspect " + sandbox()}
          act={() => (available() ? openPage("Workspace", sandbox()) : openById(sandbox()!))}
        />
      )}
      {!pending() && <Button title="Dismiss" icon="close" small plain only act={() => feedback.set(null)} />}
    </View>
  )
}

export function SandboxMenu(p: {
  id: string
  state: string
  workspace?: boolean
  show: (title: string, id: string) => void
}) {
  const running = () => p.state === "running"
  const action = (title: string, icon: string, tone: Tone, select: Click, disabled = false) => (
    <MenuItem
      destructive={title === "Delete"}
      accessibilityLabel={title}
      disabled={disabled}
      onSelect={select}
      class={row + "gap-3 px-3 rounded-md"}
      style={{ height: 34, cursor: disabled ? "default" : "pointer", opacity: disabled ? 0.5 : 1 }}
      hoverStyle={{ backgroundColor: c("hover") }}
      focusStyle={{ backgroundColor: c("active") }}
    >
      <Icon name={icon} tone={tone} />
      <Label value={title} color={tone === "red" ? "red" : "text"} />
    </MenuItem>
  )
  return (
    <Menu
      presentation="popover"
      align="end"
      offset={5}
      margin={10}
      popupStyle={{ ...box(), width: 208, padding: 5, boxShadow: "0 6px 20px #00000033" }}
      trigger={
        <View
          accessibilityLabel={p.workspace ? "Actions" : "Actions " + p.id}
          class="w-8 h-8 items-center justify-center rounded-md"
          style={{ cursor: "pointer" }}
          focusVisibleStyle={{ backgroundColor: c("active") }}
          hoverStyle={{ backgroundColor: c("active") }}
        >
          <Icon name="more" size={18} />
        </View>
      }
    >
      {!p.workspace && action("Open workspace", "box", "accent", () => openPage("Workspace", p.id))}
      {running() && action("Open terminal", "terminal", "green", () => openPage("Shell", p.id))}
      {action("Rename locally", "pencil", "dim", () => p.show("Rename locally", p.id))}
      {running() && action("Set timeout", "clock", "amber", () => p.show("Set timeout", p.id), busy())}
      {running() && action("Create snapshot", "snap", "blue", () => p.show("Create snapshot", p.id), busy())}
      {running() &&
        action("Pause", "pause", "amber", () => execute([{ id: p.id, request: { Pause: p.id } }]), busy())}
      {p.state === "paused" &&
        action("Resume", "play", "green", () => execute([{ id: p.id, request: { Resume: p.id } }]), busy())}
      <MenuSeparator class="my-1 h-px" style={{ backgroundColor: c("line") }} />
      {action("Delete", "delete", "red", () => p.show("Delete", p.id), busy())}
    </Menu>
  )
}

export function Search(p: {
  state: ReturnType<typeof signal<string>>
  placeholder: string
  focus?: (ref: any) => void
  changed?: () => void
  fill?: boolean
}) {
  return (
    <View
      class={row + "gap-2 px-2 h-[34px]"}
      style={{ ...box(), ...(p.fill ? { flex: 1 } : { width: 250 }) }}
    >
      <Icon name="search" />
      <Input
        ref={p.focus}
        placeholder={p.placeholder}
        value={p.state()}
        onChange={(e) => {
          p.state.set(e.value)
          p.changed?.()
        }}
        style={{ flex: 1, color: c("text"), fontSize: 14 }}
      />
    </View>
  )
}

export function Field(p: {
  title: string
  state: ReturnType<typeof signal<string>>
  secret?: boolean
  autoFocus?: boolean
  submit?: Click
  focus?: (ref: any) => void
}) {
  return (
    <View class="gap-1">
      <Label value={p.title} color="dim" />
      <Input
        ref={p.focus}
        accessibilityLabel={p.title}
        autoFocus={p.autoFocus}
        onSubmit={p.submit}
        masked={p.secret}
        value={p.state()}
        onChange={(e) => p.state.set(e.value)}
        style={{
          ...box(),
          height: 36,
          paddingHorizontal: 10,
          fontSize: 14,
          color: c("text"),
          backgroundColor: c("bg"),
        }}
      />
    </View>
  )
}

export function Bar(p: { fraction: number; tone: Tone }) {
  return (
    <View class="h-1 rounded-full overflow-hidden" style={{ backgroundColor: c("tab") }}>
      <View
        class="h-1 rounded-full"
        style={{ backgroundColor: c(p.tone), width: `${Math.min(100, Math.max(0, p.fraction * 100))}%` }}
      />
    </View>
  )
}

export function InlineInput(p: {
  title: string
  state: ReturnType<typeof signal<string>>
  size: number
  submit: Click
  autoFocus?: boolean
  changed?: Click
}) {
  return (
    <Input
      autoFocus={p.autoFocus}
      accessibilityLabel={p.title}
      placeholder={p.title}
      onSubmit={p.submit}
      value={p.state()}
      onChange={(e) => {
        p.state.set(e.value)
        p.changed?.()
      }}
      style={{
        flex: 1,
        height: p.size + 7,
        borderRadius: 4,
        borderWidth: 1,
        borderColor: c("accent"),
        backgroundColor: c("bg"),
        paddingHorizontal: 4,
        color: c("text"),
        fontSize: p.size,
      }}
    />
  )
}

export function GuestEditor(p: { workspace?: boolean }) {
  return (
    <View class={row + "flex-1 gap-1"} style={{ maxWidth: p.workspace ? 360 : undefined }}>
      <InlineInput
        autoFocus
        title="Display name in this browser"
        state={editValue}
        size={p.workspace ? 20 : 14}
        changed={() => editError.set("")}
        submit={() => saveGuestEdit()}
      />
      <Button
        title="Save"
        only
        small
        plain
        icon="check"
        tone="green"
        disabled={busy()}
        act={() => saveGuestEdit()}
      />
      <Button title="Cancel" only small plain icon="close" act={cancelEdit} />
      <Button
        title="Reset"
        only
        small
        plain
        icon="refresh"
        disabled={busy()}
        act={() => saveGuestEdit(true)}
      />
    </View>
  )
}

export function SnapshotEditor() {
  return (
    <View class={row + "gap-1"} style={{ width: 260 }}>
      <Icon name="snap" tone="blue" />
      <InlineInput
        autoFocus
        title="Snapshot name (optional)"
        state={snapshotName}
        size={14}
        submit={saveSnapshot}
      />
      <Button
        title="Create snapshot"
        only
        small
        plain
        icon="check"
        tone="green"
        disabled={busy()}
        act={saveSnapshot}
      />
      <Button title="Cancel snapshot" only small plain icon="close" act={cancelEdit} />
    </View>
  )
}
