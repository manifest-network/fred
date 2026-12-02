package shared

import "errors"

// Production settles an operation through the callback publisher, which takes
// the lease's delivery lock and then calls the settle functions below; they
// return no entry. These helpers take the same lock, call the same functions,
// and read back the callback the settle appended.

func (s *OperationSettlement) resolveOperationSuccessForTest(
	committed OperationReleaseCommitted,
) (CallbackEntry, error) {
	leaseUUID := committed.authority.LeaseUUID()
	unlock := s.callbacks.lockDeliveryLease(leaseUUID)
	defer unlock()
	if err := s.settleOperationSuccessCallbackLocked(committed); err != nil {
		return CallbackEntry{}, err
	}
	return s.lastCallbackForTest(leaseUUID)
}

func (s *OperationSettlement) resolveOperationFailureForTest(
	uncommitted OperationReleaseUncommitted,
	errMsg string,
) (CallbackEntry, error) {
	leaseUUID := uncommitted.authority.LeaseUUID()
	unlock := s.callbacks.lockDeliveryLease(leaseUUID)
	defer unlock()
	if err := s.settleOperationFailureCallbackLocked(uncommitted, errMsg); err != nil {
		return CallbackEntry{}, err
	}
	return s.lastCallbackForTest(leaseUUID)
}

func (s *OperationSettlement) lastCallbackForTest(leaseUUID string) (CallbackEntry, error) {
	pending, err := s.callbacks.listPending(leaseUUID)
	if err != nil {
		return CallbackEntry{}, err
	}
	if len(pending) == 0 {
		return CallbackEntry{}, errors.New("the settle appended no callback")
	}
	return pending[len(pending)-1], nil
}
