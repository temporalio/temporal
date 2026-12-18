package historydlq

import (
	"errors"

	"go.temporal.io/api/serviceerror"
	"go.temporal.io/server/chasm"
)

type ReadSegmentMessagesRequest ListEntriesRequest

type MessagePage struct {
	Messages []StoredMessage
	HasMore  bool
}

// ReadSegmentMessages copies one page of messages under one component read context.
func (s *Segment) ReadSegmentMessages(ctx chasm.Context, req ReadSegmentMessagesRequest) (MessagePage, error) {
	entries, err := s.ListEntries(ctx, ListEntriesRequest(req))
	if err != nil {
		return MessagePage{}, err
	}
	page := MessagePage{HasMore: entries.HasMore}
	for _, messageID := range entries.MessageIDs {
		message, err := s.ReadEntry(ctx, req.Segment, messageID)
		if err != nil {
			if _, corrupt := errors.AsType[*serviceerror.DataLoss](err); corrupt {
				s.logCorruptEntry(ctx, messageID, "ReadSegmentMessages", err)
			}
			return MessagePage{}, err
		}
		page.Messages = append(page.Messages, message)
	}
	return page, nil
}
