package activity

import "testing"

func TestClampDaily(t *testing.T) {
	if got := ClampDaily(0, 3); got != 3 {
		t.Errorf("未达上限应全额计入，实际 %d", got)
	}
	if got := ClampDaily(DailyScoreCap-1, 3); got != 1 {
		t.Errorf("接近上限应只补差额，实际 %d", got)
	}
	if got := ClampDaily(DailyScoreCap, 3); got != 0 {
		t.Errorf("达上限后应为 0，实际 %d", got)
	}
	if got := ClampDaily(DailyScoreCap+10, 3); got != 0 {
		t.Errorf("超上限后应为 0，实际 %d", got)
	}
}

func TestScoreConstants(t *testing.T) {
	// 单行注释：权重与 004 迁移的生成列绑定，改动必须同步迁移，测试仅锁定当前口径（决策 D2）。
	if ScorePerMessage != 3 || ScorePerOnlineMinute != 1 || ScorePerLogin != 5 || DailyScoreCap != 600 {
		t.Fatalf("计分权重与决策 D2 不一致: %d/%d/%d/%d",
			ScorePerMessage, ScorePerOnlineMinute, ScorePerLogin, DailyScoreCap)
	}
}
