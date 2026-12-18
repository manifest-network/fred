package testutil

// RsyncSenderOptions pins the protocol 31 server options shared by the
// local sender and the bridge's expected remote command. Only the latter
// includes rsync's additional quiet flag. Keep this test expectation
// independent of both production argument lists.
const RsyncSenderOptions = "lHogtpAXrxSe.iLsfxCIvu"
