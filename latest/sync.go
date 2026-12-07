package latest

import (
	"fmt"
)

func (self *database) Sync() error {
	self.lockWrite()
	defer self.locker.Unlock()
	if self.journal != nil {
		if err := self.report(self.checkpoint()); err != nil {
			return fmt.Errorf("series.Sync failed: %w", err)
		}
		return nil
	} else if err := self.report(self.sync()); err != nil {
		return fmt.Errorf("series.Sync failed: %w", err)
	}
	return nil
}

func (self *database) sync() error {
	if err := self.checkAccess(ModeReadOnly); err != nil {
		return fmt.Errorf("failed to check access: %w", err)
	}
	for index := range self.files {
		self.packFile(&self.files[index])
	}
	for index := range self.files {
		if file := &self.files[index]; file.store != nil {
			if err := self.settleFile(file); err != nil {
				return fmt.Errorf("failed to store packed data file: %w", err)
			} else if err = syncPath(self.dataPath(file.name)); err != nil {
				return fmt.Errorf("failed to sync packed data file: %w", err)
			}
		} else if !file.dirty || file.packed {
			continue
		} else if err := syncData(file.data[:file.offset+file.count*self.config.RecordSize]); err != nil {
			return fmt.Errorf("failed to sync data file '%v': %w", self.dataPath(file.name), err)
		} else {
			file.dirty = false
		}
	}
	if err := syncPath(self.path); err != nil {
		return fmt.Errorf("failed to sync directory: %w", err)
	}
	return nil
}
