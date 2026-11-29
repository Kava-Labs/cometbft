package armor

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestArmor(t *testing.T) {
	blockType := "MINT TEST"
	data := []byte("somedata")
	armorStr := EncodeArmor(blockType, nil, data)

	// The legacy x/crypto encoder included the CRC24 in its output.
	require.Equal(t, "-----BEGIN MINT TEST-----\n\nc29tZWRhdGE=\n=dcN7\n-----END MINT TEST-----", armorStr)

	// Decode armorStr and test for equivalence.
	blockType2, _, data2, err := DecodeArmor(armorStr)
	require.Nil(t, err, "%+v", err)
	assert.Equal(t, blockType, blockType2)
	assert.Equal(t, data, data2)
}

func TestDecodeArmorChecksum(t *testing.T) {
	const header = "-----BEGIN MINT TEST-----\nVersion: 1\n\n"
	const body = "c29tZWRhdGE=\n"
	const end = "-----END MINT TEST-----"
	const valid = header + body + "=dcN7\n" + end
	const unchecked = header + body + end
	const bad = header + body + "=AAAA\n" + end
	for name, input := range map[string]string{
		"legacy export":                 valid,
		"no checksum":                   unchecked,
		"CRLF":                          strings.ReplaceAll(valid, "\n", "\r\n"),
		"preamble":                      "preamble\n" + valid,
		"bad header before valid block": "-----BEGIN OTHER-----\ninvalid header\n=AAAA\n" + valid,
		"ignore next block":             unchecked + "\n" + bad,
	} {
		t.Run(name, func(t *testing.T) {
			kind, headers, data, err := DecodeArmor(input)
			require.NoError(t, err)
			require.Equal(t, "MINT TEST", kind)
			require.Equal(t, "1", headers["Version"])
			require.Equal(t, []byte("somedata"), data)
		})
	}
	for name, input := range map[string]string{
		"wrong checksum":            bad,
		"invalid checksum encoding": header + body + "=????\n" + end,
		"missing footer":            header + body + "=dcN7",
		"bad first block":           bad + "\n" + valid,
	} {
		t.Run(name, func(t *testing.T) {
			_, _, data, err := DecodeArmor(input)
			require.Error(t, err)
			require.Nil(t, data)
		})
	}
}

func TestDecodeMultilineArmor(t *testing.T) {
	data := []byte(strings.Repeat("multiple lines of armored data", 16))
	_, _, decoded, err := DecodeArmor(EncodeArmor("TEST", nil, data))
	require.NoError(t, err)
	require.Equal(t, data, decoded)
}
