package hardcoretogether

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"time"

	"go.minekube.com/brigodier"
	"go.minekube.com/gate/pkg/command"

	"github.com/minekube/gate-plugin-template/plugins/hardcoretogether/managerclient"
)

// jst is used to display timestamps (Manager always sends UTC, docs/
// protocol-gate-manager.md 3.6節) in a form Japanese-speaking players read
// more naturally. Fixed offset rather than time.LoadLocation("Asia/Tokyo")
// so this doesn't depend on a tzdata package being present in the container.
var jst = time.FixedZone("JST", 9*60*60)

// savedataCommand implements /savedata (docs/specification.md 2.2節). Manager
// flattens all challengeIds' events without sorting them
// (docs/architecture-manager.md 5節 AggregateSaveData); formatSaveDataReport
// re-groups them per challengeId (chronological within and across groups)
// before display — see docs/architecture-gate.md 変更履歴 for why grouped
// display was chosen over one time-merged log across challenges.
func savedataCommand(d *deps) brigodier.LiteralNodeBuilder {
	return brigodier.Literal("savedata").Executes(command.Command(func(ctx *command.Context) error {
		reqCtx, cancel := context.WithTimeout(context.Background(), commandTimeout)
		defer cancel()

		events, err := d.client.SaveData(reqCtx)
		if err != nil {
			return ctx.Source.SendMessage(errorText("Managerと通信できません: " + err.Error()))
		}
		if len(events) == 0 {
			return ctx.Source.SendMessage(infoText("挑戦記録はまだありません"))
		}

		return ctx.Source.SendMessage(infoText(formatSaveDataReport(events)))
	}))
}

// formatSaveDataReport groups events by challengeId (each challengeId is one
// playthrough, docs/specification.md 5.5節) and renders them oldest-first,
// both across groups and within each group.
func formatSaveDataReport(events []managerclient.RecordEvent) string {
	type group struct {
		challengeID string
		events      []managerclient.RecordEvent
	}
	var groups []*group
	byID := map[string]*group{}
	for _, e := range events {
		g, ok := byID[e.ChallengeID]
		if !ok {
			g = &group{challengeID: e.ChallengeID}
			byID[e.ChallengeID] = g
			groups = append(groups, g)
		}
		g.events = append(g.events, e)
	}
	for _, g := range groups {
		sort.SliceStable(g.events, func(i, j int) bool {
			return g.events[i].Timestamp < g.events[j].Timestamp
		})
	}
	sort.SliceStable(groups, func(i, j int) bool {
		return groups[i].events[0].Timestamp < groups[j].events[0].Timestamp
	})

	var b strings.Builder
	fmt.Fprintf(&b, "=== 挑戦記録（%d挑戦 / %dイベント） ===", len(groups), len(events))
	for _, g := range groups {
		fmt.Fprintf(&b, "\n\n▼ 挑戦 %s", shortChallengeID(g.challengeID))
		for _, e := range g.events {
			b.WriteString("\n")
			b.WriteString(formatRecordEvent(e))
		}
	}
	return b.String()
}

func formatRecordEvent(e managerclient.RecordEvent) string {
	ts := formatTimestamp(e.Timestamp)
	elapsed := formatElapsed(e.ElapsedTime)
	switch e.Type {
	case "death":
		name := "?"
		if e.DeadPlayer != nil {
			name = e.DeadPlayer.Name
		}
		line := fmt.Sprintf("  [%s] %s が死亡（経過 %s）", ts, name, elapsed)
		if e.KillLog != "" {
			line += fmt.Sprintf("\n      %s", e.KillLog)
		}
		return line
	case "clear":
		return fmt.Sprintf("  [%s] クリア%s（経過 %s）", ts, formatTrigger(e.Trigger), elapsed)
	case "save":
		name := e.ArchiveName
		if name == "" {
			name = "（無題）"
		}
		return fmt.Sprintf("  [%s] セーブ%s「%s」（経過 %s）", ts, formatTrigger(e.Trigger), name, elapsed)
	default:
		return fmt.Sprintf("  [%s] %s（経過 %s）", ts, e.Type, elapsed)
	}
}

// formatTrigger describes what caused a save/clear event, or "" if there is
// nothing worth showing (no trigger, or a kind formatSaveDataReport doesn't
// know how to describe). Boss mob names are shown as their bare (namespace-
// stripped) entity ID rather than a translated name: boss lists are
// per-deployment config and may reference any modded entity, so a hardcoded
// translation table would inevitably be incomplete and need upkeep.
func formatTrigger(t *managerclient.Trigger) string {
	if t == nil {
		return ""
	}
	switch t.Kind {
	case "boss":
		mob := t.MobID
		if i := strings.LastIndex(mob, ":"); i >= 0 {
			mob = mob[i+1:] // drop the namespace, e.g. "twilightforest:ur_ghast" -> "ur_ghast"
		}
		if mob == "" {
			return "（ボス討伐）"
		}
		return fmt.Sprintf("（%s討伐）", mob)
	case "manual":
		return "（手動）"
	default:
		return ""
	}
}

// formatTimestamp renders a Manager RFC3339 timestamp for display, or
// returns it unchanged if it doesn't parse (never expected in practice, but
// showing the raw value beats silently dropping it).
func formatTimestamp(ts string) string {
	t, err := time.Parse(time.RFC3339, ts)
	if err != nil {
		return ts
	}
	return t.In(jst).Format("2006-01-02 15:04")
}

// formatElapsed renders a duration the way a player would say it out loud,
// omitting leading zero units (e.g. "45秒", "12分03秒", "1時間02分03秒").
func formatElapsed(seconds int64) string {
	d := time.Duration(seconds) * time.Second
	h := int(d / time.Hour)
	m := int(d/time.Minute) % 60
	s := int(d/time.Second) % 60
	switch {
	case h > 0:
		return fmt.Sprintf("%d時間%02d分%02d秒", h, m, s)
	case m > 0:
		return fmt.Sprintf("%d分%02d秒", m, s)
	default:
		return fmt.Sprintf("%d秒", s)
	}
}

// shortChallengeID truncates a challengeId for display. challengeId is never
// taken as command input (docs/specification.md 5.5節 — /load etc. address
// archives by name, not challengeId), so this is purely cosmetic grouping,
// not an identifier players need to copy back out.
func shortChallengeID(id string) string {
	const n = 8
	if len(id) <= n {
		return id
	}
	return id[:n]
}

// senpanCommand implements /senpan list|count (docs/specification.md 2.2節).
func senpanCommand(d *deps) brigodier.LiteralNodeBuilder {
	run := func(mode string) brigodier.Command {
		return command.Command(func(ctx *command.Context) error {
			reqCtx, cancel := context.WithTimeout(context.Background(), commandTimeout)
			defer cancel()

			entries, err := d.client.Senpan(reqCtx, mode)
			if err != nil {
				return ctx.Source.SendMessage(errorText("Managerと通信できません: " + err.Error()))
			}
			if len(entries) == 0 {
				return ctx.Source.SendMessage(infoText("戦犯はいません"))
			}

			var b strings.Builder
			for _, e := range entries {
				fmt.Fprintf(&b, "%s: %d回\n", e.Player.Name, e.Count)
			}
			return ctx.Source.SendMessage(infoText(b.String()))
		})
	}

	return brigodier.Literal("senpan").
		Then(brigodier.Literal("list").Executes(run("list"))).
		Then(brigodier.Literal("count").Executes(run("count")))
}
