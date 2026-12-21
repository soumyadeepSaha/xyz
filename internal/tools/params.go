package tools

import "github.com/soumyadeepSaha/xyz/internal/inventory/inventorydb"

func countParams(key string) inventorydb.CountOutboxForKeyParams {
	return inventorydb.CountOutboxForKeyParams{PartitionKey: key}
}
