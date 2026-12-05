package store_turso

import "bytes"

func outlineMetaVia(blob []byte, via string) (bool, error) {
	if isFlatMeta(blob) {
		d := &metaDecoder{buf: blob[2:]}
		count, err := d.readCount()
		if err != nil {
			return false, err
		}
		for range count {
			key, err := d.readRawString()
			if err != nil {
				return false, err
			}
			if bytes.Equal(key, []byte("via")) {
				value, err := d.readValue()
				return value == via, err
			}
			if err := d.skipValue(); err != nil {
				return false, err
			}
		}
		return false, nil
	}
	meta, err := decodeMeta(blob)
	return meta["via"] == via, err
}
