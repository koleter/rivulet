package txn

import core "dbplan/framework/api"

func uncertain(id string, err error) error {
	return core.E(core.InDoubt, "transaction %s requires retry/recovery: %v", id, err)
}
