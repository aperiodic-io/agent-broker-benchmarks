package adapters

import (
	"testing"

	iggy "github.com/apache/iggy/foreign/go/contracts"
)

func TestIggyRequiresPersistedMessages(t *testing.T) {
	topic := &iggy.TopicDetails{Topic: iggy.Topic{PartitionsCount: 12}}
	if validateIggyTopic(topic) == nil {
		t.Fatal("an absent durability option cannot qualify")
	}
	topic.Options = map[string]iggy.HeaderValue{"durability": iggy.DurabilityOption(iggy.DurabilityReplicated).Value}
	if validateIggyTopic(topic) == nil {
		t.Fatal("replicated completion cannot qualify")
	}
	topic.Options["durability"] = iggy.DurabilityOption(iggy.DurabilityPersisted).Value
	if err := validateIggyTopic(topic); err != nil {
		t.Fatal(err)
	}
}
