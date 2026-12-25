package view

import (
	s "github.com/egoist/mygo/style"
)

var (
	pageStyle = s.Of(
		s.Width(s.Fill),
		s.Height(s.Fill),
		s.Background(s.Palette.Background),
		s.Padding(16),
		s.Gap(12),
	)

	flyoutPageStyle = s.Of(
		s.Width(s.Fill),
		s.Height(s.Fill),
		s.Background(s.Palette.Background),
		s.Padding(14),
		s.Gap(10),
	)

	rowStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Gap(8),
	)

	rowCenterStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(8),
	)

	toolbarRowStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(8),
		s.Wrap(true),
	)

	cardStyle = s.Of(
		s.Background(s.Palette.Surface),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.Radius(8),
		s.Padding(12),
		s.Gap(8),
	)

	kpiCardStyle = s.Of(
		s.Grow(1),
		s.MinWidth(0),
		s.Background(s.Palette.Surface),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.Radius(8),
		s.Padding(10, 12),
		s.Gap(2),
	)

	listItemStyle = s.Of(
		s.Background(s.Palette.Surface),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
		s.Radius(6),
		s.Padding(8, 10),
		s.Gap(4),
	)

	scrollAreaStyle = s.Of(
		s.Grow(1),
		s.Height(0),
	)

	scrollContentStyle = s.Of(
		s.Gap(12),
		s.PaddingRight(4),
	)

	sectionStyle = s.Of(
		s.Gap(6),
	)

	titleStyle = s.Of(
		s.FontSize(18),
		s.FontWeight(s.Bold),
		s.TextColor(s.Palette.Text),
	)

	flyoutTitleStyle = s.Of(
		s.FontSize(15),
		s.FontWeight(s.Bold),
		s.TextColor(s.Palette.Text),
	)

	sectionTitleStyle = s.Of(
		s.FontSize(13),
		s.FontWeight(s.Semibold),
		s.TextColor(s.Palette.Text),
	)

	bodyStyle = s.Of(
		s.FontSize(13),
		s.TextColor(s.Palette.Text),
	)

	bodyStrongStyle = s.Of(
		s.FontSize(13),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.Text),
	)

	mutedStyle = s.Of(
		s.FontSize(12),
		s.TextColor(s.Palette.TextMuted),
	)

	smallMutedStyle = s.Of(
		s.FontSize(11),
		s.TextColor(s.Palette.TextMuted),
	)

	metricValueStyle = s.Of(
		s.FontSize(16),
		s.FontWeight(s.Semibold),
		s.TextColor(s.Palette.Text),
	)

	metricLabelStyle = s.Of(
		s.FontSize(11),
		s.TextColor(s.Palette.TextMuted),
	)

	ellipsisTextStyle = s.Of(
		s.FontSize(12),
		s.FontWeight(s.Medium),
		s.TextColor(s.Palette.Text),
		s.NoWrap(true),
		s.MaxLines(1),
		s.Ellipsis("..."),
		s.Grow(1),
		s.MinWidth(0),
	)

	statusPillStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(6),
		s.Padding(4, 10),
		s.Radius(999),
		s.Background(s.Palette.Surface),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Border),
	)

	statusDotBaseStyle = s.Of(
		s.Width(10),
		s.Height(10),
		s.Radius(5),
		s.NoShrink(true),
	)

	conflictBadgeStyle = s.Of(
		s.Background(s.Palette.Warning),
		s.BorderWidth(0),
		s.TextColor(s.Hex("#111827")),
		s.FontSize(11),
		s.FontWeight(s.Semibold),
		s.Padding(4, 9),
		s.Radius(999),
	)

	bannerErrStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(8),
		s.Padding(8, 12),
		s.Radius(6),
		s.Background(s.Palette.Danger.Alpha(0.12)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Danger.Alpha(0.45)),
	)

	bannerWarnStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(8),
		s.Padding(8, 12),
		s.Radius(6),
		s.Background(s.Palette.Warning.Alpha(0.14)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Warning.Alpha(0.5)),
	)

	bannerInfoStyle = s.Of(
		s.Direction(s.Horizontal),
		s.Align(s.Center),
		s.Gap(8),
		s.Padding(8, 12),
		s.Radius(6),
		s.Background(s.Palette.Accent.Alpha(0.12)),
		s.BorderWidth(1),
		s.BorderColor(s.Palette.Accent.Alpha(0.4)),
	)

	errorTextStyle = s.Of(
		s.FontSize(12),
		s.TextColor(s.Palette.Danger),
	)
)

func statusColor(state string) s.Color {
	switch state {
	case "idle":
		return s.Palette.Success
	case "scanning", "syncing":
		return s.Palette.Accent
	case "paused", "conflict":
		return s.Palette.Warning
	case "degraded", "disconnected":
		return s.Palette.Danger
	case "offline":
		return s.Palette.TextMuted
	default:
		return s.Palette.TextMuted
	}
}
