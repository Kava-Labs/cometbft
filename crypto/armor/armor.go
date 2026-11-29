package armor

import (
	"bytes"
	"encoding/base64"
	"fmt"
	"io"
	"strings"

	"github.com/ProtonMail/go-crypto/openpgp/armor"
)

func EncodeArmor(blockType string, headers map[string]string, data []byte) string {
	buf := new(bytes.Buffer)
	w, err := armor.Encode(buf, blockType, headers)
	if err != nil {
		panic(fmt.Errorf("could not encode ascii armor: %s", err))
	}
	_, err = w.Write(data)
	if err != nil {
		panic(fmt.Errorf("could not encode ascii armor: %s", err))
	}
	err = w.Close()
	if err != nil {
		panic(fmt.Errorf("could not encode ascii armor: %s", err))
	}
	return buf.String()
}

func DecodeArmor(armorStr string) (blockType string, headers map[string]string, data []byte, err error) {
	input := &armorInput{remaining: armorStr}
	block, err := armor.Decode(input)
	if err != nil {
		return "", nil, nil, err
	}
	data, err = io.ReadAll(block.Body)
	if err != nil {
		return "", nil, nil, err
	}
	// ProtonMail stops at a checksum but ignores its value. Legacy key exports
	// use that optional checksum to detect accidental corruption.
	if line := strings.TrimSpace(input.last); len(line) == 5 && line[0] == '=' {
		footer, _, _ := strings.Cut(input.remaining, "\n")
		if !strings.HasPrefix(strings.TrimSpace(footer), "-----END ") || line[1:] != crc24Base64(data) {
			return "", nil, nil, armor.ArmorCorrupt
		}
	}
	return block.Type, block.Header, data, nil
}

// Supply at most one line per read so the decoder cannot buffer past the
// checksum or footer of the block it actually selected.
type armorInput struct {
	remaining string
	last      string
}

func (in *armorInput) Read(p []byte) (int, error) {
	if len(in.remaining) == 0 {
		return 0, io.EOF
	}
	line := in.remaining[:min(len(p), len(in.remaining))]
	if i := strings.IndexByte(line, '\n'); i >= 0 {
		line = line[:i+1]
	}
	in.last = line
	in.remaining = in.remaining[len(line):]
	return copy(p, line), nil
}

// CRC-24 for OpenPGP ASCII armor, RFC 4880 section 6.1.
func crc24Base64(data []byte) string {
	var crc uint32 = 0xB704CE
	for _, b := range data {
		crc ^= uint32(b) << 16
		for range 8 {
			crc <<= 1
			if crc&0x1000000 != 0 {
				crc ^= 0x1864CFB
			}
		}
	}
	return base64.StdEncoding.EncodeToString([]byte{byte(crc >> 16), byte(crc >> 8), byte(crc)})
}
