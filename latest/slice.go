package latest

import (
	"fmt"
)

func (self *database) checkSlice(slice Slice) error {
	if err := slice.Err(); err != nil {
		return fmt.Errorf("invalid slice: %w", err)
	} else if slice.Size() != self.config.RecordSize {
		return fmt.Errorf("element size (%v) does not match record size (%v)",
			slice.Size(), self.config.RecordSize)
	}
	return nil
}
