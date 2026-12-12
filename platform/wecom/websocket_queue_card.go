package wecom

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/chenhg5/cc-connect/core"
)

const (
	queueKeyPrefix  = "queue:"
	queueTaskPrefix = "ccq_"
)

type wsCardEvent struct {
	EventKey string `json:"event_key"`
	TaskID   string `json:"task_id"`
}

// A card callback can omit chatid. Keep only routing metadata on the bot
// connection, never user text or user/chat identifiers in the button key.
type wsQueueCard struct {
	choiceID string
	reply    wsReplyContext
	expires  time.Time
}

type wsQueueCards struct {
	mu     sync.Mutex
	byTask map[string]wsQueueCard
}

func (c *wsQueueCards) remember(task string, card wsQueueCard) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.byTask == nil {
		c.byTask = make(map[string]wsQueueCard)
	}
	now := time.Now()
	for k, v := range c.byTask {
		if now.After(v.expires) {
			delete(c.byTask, k)
		}
	}
	if len(c.byTask) >= 4096 {
		return false // prefer a text prompt over an unroutable card
	}
	card.expires = now.Add(24 * time.Hour)
	c.byTask[task] = card
	return true
}

func (p *WSPlatform) ReplyQueueChoice(ctx context.Context, replyCtx any, choiceID string, card *core.Card) error {
	rc, ok := replyCtx.(wsReplyContext)
	if !ok || rc.state == nil || rc.reqID == "" || rc.chatID == "" || rc.userID == "" || choiceID == "" {
		return errors.New("wecom-ws: missing callback for queue card")
	}
	payload, err := buildWeComTemplateCard(card)
	if err != nil {
		return err
	}
	buttons, ok := payload["button_list"].([]map[string]any)
	if !ok || len(buttons) != 2 {
		return errors.New("wecom-ws: invalid queue card actions")
	}
	taskID, ok := payload["task_id"].(string)
	if !ok || taskID == "" {
		return errors.New("wecom-ws: missing queue card task ID")
	}
	task := queueTaskPrefix + taskID
	payload["task_id"] = task
	for _, button := range buttons {
		action, _ := button["key"].(string)
		if action != "1" && action != "2" {
			return errors.New("wecom-ws: invalid queue card button")
		}
		button["key"] = queueKeyPrefix + task + ":" + action
	}
	// Register before writing: a fast click may arrive before the ACK.
	if !p.queueCards.remember(task, wsQueueCard{choiceID: choiceID, reply: rc}) {
		return errors.New("wecom-ws: queue card routing table full")
	}
	return p.replyTemplateCard(ctx, rc, payload)
}

func (p *WSPlatform) handleQueueCard(event wsCardEvent, user, chat, msgID string) {
	key, ok := strings.CutPrefix(event.EventKey, queueKeyPrefix)
	task, action, found := strings.Cut(key, ":")
	if !ok || !found || (action != "1" && action != "2") || (event.TaskID != "" && event.TaskID != task) {
		return
	}
	p.queueCards.mu.Lock()
	card, ok := p.queueCards.byTask[task]
	p.queueCards.mu.Unlock()
	rc := card.reply
	if !ok || time.Now().After(card.expires) || user != rc.userID || (chat != "" && chat != rc.chatID) {
		return
	}
	// A button event is not a message callback. Group confirmations keep the
	// original message's reply context and share its ACK lock with the answer.
	if msgID == "" {
		msgID = event.EventKey
	}
	msgID = "queue-event:" + msgID
	if p.dedup.IsDuplicate(msgID) {
		return
	}
	go p.handler(p, &core.Message{
		SessionKey: fmt.Sprintf("wecom:%s:%s", rc.chatID, user),
		Platform:   p.Name(), MessageID: msgID, UserID: user, UserName: user,
		ChatID: rc.chatID, ChatName: rc.chatID, ChatType: rc.chatType,
		QueueChoiceID: card.choiceID, Content: action,
		ReplyCtx: rc,
	})
}
