package engine
package engine

import (
	"encoding/json"
	"github.com/jackc/pglogrepl"
)

func DecodeTuple(rel *pglogrepl.RelationMessage, tuple *pglogrepl.TupleData) map[string]interface{} {
	values := make(map[string]interface{})
	if tuple == nil {
		return values
	}

	for idx, col := range tuple.Columns {
		colName := rel.Columns[idx].Name
		if col.DataType == 't' || col.DataType == 'n' {
			values[colName] = string(col.Data)
		} else {
			values[colName] = string(col.Data)
		}
	}
	return values
}

func CreatePayload(action string, table string, data map[string]interface{}) []byte {
	payload := map[string]interface{}{
		"action":    action,
		"table":     table,
		"data":      data,
		"timestamp":  "now", // You can add actual time here
	}
	bytes, _ := json.Marshal(payload)
	return bytes
}