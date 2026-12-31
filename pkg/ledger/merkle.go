package ledger

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"math/bits"
	"strconv"
	"strings"
	"time"
	"unicode"
)

const AuditProofVersion = "v1"

// MerkleProofStep is one sibling hash in an RFC 6962 / RFC 9162 inclusion proof.
// Position ("left" or "right") is advisory metadata; verification always derives hash order
// strictly from (index, treeSize) per RFC 9162 section 2.1.3.2.
type MerkleProofStep struct {
	SiblingHash string `json:"sibling_hash"`
	Position    string `json:"position"`
}

// AuditProofBundle is a self-contained offline audit proof for a single journal entry.
// HeadHash is informational snapshot metadata and is never treated as a trusted cryptographic anchor.
type AuditProofBundle struct {
	ProofVersion      string            `json:"proof_version"`
	TenantID          string            `json:"tenant_id"`
	UpToSeq           uint64            `json:"up_to_seq"`
	HeadHash          string            `json:"head_hash"`
	MerkleRoot        string            `json:"merkle_root"`
	Entry             JournalEntry      `json:"entry"`
	EntryCommittedNs  int64             `json:"entry_committed_ns"`
	EntryMetadataJSON string            `json:"entry_metadata_json"`
	InclusionProof    []MerkleProofStep `json:"inclusion_proof"`
	AnchorSeq         uint64            `json:"anchor_seq,omitempty"`
	AnchorMerkleRoot  string            `json:"anchor_merkle_root,omitempty"`
	ConsistencyProof  []string          `json:"consistency_proof,omitempty"`
}

// AnchorVerifyOptions specifies out-of-band trusted Merkle roots for offline proof verification.
type AnchorVerifyOptions struct {
	ExpectRoot       string
	ExpectAnchorRoot string
	ExpectAnchorSeq  uint64
}

// ProofVerificationResult reports both cryptographic self-consistency and trusted anchor coverage.
type ProofVerificationResult struct {
	Verified       bool   `json:"verified"`
	SelfConsistent bool   `json:"self_consistent"`
	Anchored       bool   `json:"anchored"`
	Status         string `json:"status"`
	TenantID       string `json:"tenant_id,omitempty"`
	EntrySeq       uint64 `json:"entry_seq,omitempty"`
	UpToSeq        uint64 `json:"up_to_seq,omitempty"`
	MerkleRoot     string `json:"merkle_root,omitempty"`
	AnchorSeq      uint64 `json:"anchor_seq,omitempty"`
	Error          string `json:"error,omitempty"`
}

// streamingMerkleAcc computes the exact RFC 6962 Merkle Tree Hash in O(log N) fixed stack memory.
type streamingMerkleAcc struct {
	peaks [64][32]byte
	count uint64
}

func (s *streamingMerkleAcc) AddEntryHash(entryHash [32]byte) {
	cur := MerkleLeafHash(entryHash)
	c := s.count
	for bit := 0; bit < 64; bit++ {
		if (c & 1) == 0 {
			s.peaks[bit] = cur
			break
		}
		cur = MerkleNodeHash(s.peaks[bit], cur)
		c >>= 1
	}
	s.count++
}

func (s *streamingMerkleAcc) Root() [32]byte {
	if s.count == 0 {
		return sha256.Sum256(nil)
	}
	var acc [32]byte
	hasAcc := false
	c := s.count
	for bit := 0; bit < 64 && c != 0; bit++ {
		if (c & 1) == 1 {
			if !hasAcc {
				acc = s.peaks[bit]
				hasAcc = true
			} else {
				acc = MerkleNodeHash(s.peaks[bit], acc)
			}
		}
		c >>= 1
	}
	return acc
}

// MerkleLeafHash computes SHA256(0x00 || entryHash[32]) per RFC 6962 / RFC 9162.
func MerkleLeafHash(entryHash [32]byte) [32]byte {
	var buf [33]byte
	buf[0] = 0x00
	copy(buf[1:], entryHash[:])
	return sha256.Sum256(buf[:])
}

// MerkleNodeHash computes SHA256(0x01 || left[32] || right[32]) per RFC 6962 / RFC 9162.
func MerkleNodeHash(left, right [32]byte) [32]byte {
	var buf [65]byte
	buf[0] = 0x01
	copy(buf[1:33], left[:])
	copy(buf[33:65], right[:])
	return sha256.Sum256(buf[:])
}

func largestPowerOfTwoLessThan(n uint64) uint64 {
	return uint64(1) << (bits.Len64(n-1) - 1)
}

func computeMerkleSubtree(entryHashes [][32]byte) [32]byte {
	n := uint64(len(entryHashes))
	if n == 0 {
		return sha256.Sum256(nil)
	}
	if n == 1 {
		return MerkleLeafHash(entryHashes[0])
	}
	k := largestPowerOfTwoLessThan(n)
	return MerkleNodeHash(computeMerkleSubtree(entryHashes[:k]), computeMerkleSubtree(entryHashes[k:]))
}

// ComputeMerkleRoot computes the RFC 6962 / RFC 9162 binary SHA-256 Merkle root over entryHashes.
func ComputeMerkleRoot(entryHashes [][32]byte) [32]byte {
	var acc streamingMerkleAcc
	for _, h := range entryHashes {
		acc.AddEntryHash(h)
	}
	return acc.Root()
}

// BuildMerkleInclusionProof constructs the RFC 9162 section 2.1.3.2 audit path for leaf index (0-based).
func BuildMerkleInclusionProof(entryHashes [][32]byte, index uint64) ([]MerkleProofStep, error) {
	n := uint64(len(entryHashes))
	if n == 0 || index >= n {
		return nil, fmt.Errorf("%w: inclusion proof index %d out of range for tree size %d", ErrSequenceOutOfRange, index, n)
	}
	steps := buildInclusionRecursive(entryHashes, index)
	if steps == nil {
		steps = []MerkleProofStep{}
	}
	return steps, nil
}

func buildInclusionRecursive(leaves [][32]byte, m uint64) []MerkleProofStep {
	n := uint64(len(leaves))
	if n <= 1 {
		return nil
	}
	k := largestPowerOfTwoLessThan(n)
	if m < k {
		sub := buildInclusionRecursive(leaves[:k], m)
		sib := computeMerkleSubtree(leaves[k:])
		return append(sub, MerkleProofStep{SiblingHash: hex.EncodeToString(sib[:]), Position: "right"})
	}
	sub := buildInclusionRecursive(leaves[k:], m-k)
	sib := computeMerkleSubtree(leaves[:k])
	return append(sub, MerkleProofStep{SiblingHash: hex.EncodeToString(sib[:]), Position: "left"})
}

func decodeHex32(s string) ([32]byte, error) {
	var out [32]byte
	raw, err := hex.DecodeString(strings.TrimSpace(s))
	if err != nil || len(raw) != 32 {
		return out, fmt.Errorf("%w: expected 64-char hex SHA-256 digest", ErrIntegrityViolation)
	}
	copy(out[:], raw)
	return out, nil
}

// VerifyMerkleInclusionProof verifies an RFC 9162 section 2.1.3.2 inclusion proof strictly from
// (index, treeSize), rejecting wrong-length proofs and treating step.Position as advisory only.
func VerifyMerkleInclusionProof(entryHash [32]byte, index, treeSize uint64, proof []MerkleProofStep, expectedRoot [32]byte) error {
	if treeSize == 0 || index >= treeSize {
		return fmt.Errorf("%w: invalid inclusion bounds index=%d tree_size=%d", ErrIntegrityViolation, index, treeSize)
	}

	fn := index
	sn := treeSize - 1
	var wantSides []string
	for sn != 0 {
		if fn&1 == 1 || fn == sn {
			wantSides = append(wantSides, "left")
			for fn&1 == 0 && fn != 0 {
				fn >>= 1
				sn >>= 1
			}
		} else {
			wantSides = append(wantSides, "right")
		}
		fn >>= 1
		sn >>= 1
	}

	if len(proof) != len(wantSides) {
		return fmt.Errorf("%w: inclusion proof length=%d want=%d", ErrIntegrityViolation, len(proof), len(wantSides))
	}

	r := MerkleLeafHash(entryHash)
	for i, side := range wantSides {
		step := proof[i]
		if step.Position != "" && step.Position != side {
			return fmt.Errorf("%w: inclusion proof step %d advisory position=%q disagrees with RFC path side=%q", ErrIntegrityViolation, i, step.Position, side)
		}
		sib, err := decodeHex32(step.SiblingHash)
		if err != nil {
			return fmt.Errorf("%w: inclusion proof step %d invalid sibling hash", ErrIntegrityViolation, i)
		}
		if side == "left" {
			r = MerkleNodeHash(sib, r)
		} else {
			r = MerkleNodeHash(r, sib)
		}
	}

	if r != expectedRoot {
		return fmt.Errorf("%w: inclusion proof root mismatch", ErrIntegrityViolation)
	}
	return nil
}

// BuildMerkleConsistencyProof constructs the RFC 9162 section 2.1.4.2 consistency proof between
// tree size first and len(entryHashes).
func BuildMerkleConsistencyProof(entryHashes [][32]byte, first uint64) ([]string, error) {
	second := uint64(len(entryHashes))
	if first == 0 || second == 0 || first > second {
		return nil, fmt.Errorf("%w: invalid consistency bounds first=%d second=%d", ErrSequenceOutOfRange, first, second)
	}
	if first == second {
		return []string{}, nil
	}
	nodes := buildConsistencyRecursive(first, entryHashes, true)
	out := make([]string, len(nodes))
	for i, h := range nodes {
		out[i] = hex.EncodeToString(h[:])
	}
	return out, nil
}

func buildConsistencyRecursive(m uint64, leaves [][32]byte, complete bool) [][32]byte {
	n := uint64(len(leaves))
	if m == n {
		if complete {
			return nil
		}
		return [][32]byte{computeMerkleSubtree(leaves)}
	}
	k := largestPowerOfTwoLessThan(n)
	if m <= k {
		sub := buildConsistencyRecursive(m, leaves[:k], complete)
		return append(sub, computeMerkleSubtree(leaves[k:]))
	}
	sub := buildConsistencyRecursive(m-k, leaves[k:], false)
	return append(sub, computeMerkleSubtree(leaves[:k]))
}

// VerifyMerkleConsistencyProof verifies an RFC 9162 section 2.1.4.2 consistency proof between
// (first, firstRoot) and (second, secondRoot), rejecting truncated or padded proofs.
func VerifyMerkleConsistencyProof(first, second uint64, firstRoot, secondRoot [32]byte, proof []string) error {
	if first == 0 || second == 0 || first > second {
		return fmt.Errorf("%w: invalid consistency bounds first=%d second=%d", ErrIntegrityViolation, first, second)
	}
	if first == second {
		if len(proof) != 0 || firstRoot != secondRoot {
			return fmt.Errorf("%w: identical-size consistency proof mismatch", ErrIntegrityViolation)
		}
		return nil
	}
	if len(proof) == 0 {
		return fmt.Errorf("%w: empty consistency proof for first=%d < second=%d", ErrIntegrityViolation, first, second)
	}

	nodes := make([][32]byte, 0, len(proof)+1)
	if first&(first-1) == 0 {
		nodes = append(nodes, firstRoot)
	}
	for i, hexNode := range proof {
		h, err := decodeHex32(hexNode)
		if err != nil {
			return fmt.Errorf("%w: consistency proof step %d invalid digest", ErrIntegrityViolation, i)
		}
		nodes = append(nodes, h)
	}

	fn := first - 1
	sn := second - 1
	for fn&1 == 1 {
		fn >>= 1
		sn >>= 1
	}

	fr := nodes[0]
	sr := nodes[0]
	for _, c := range nodes[1:] {
		if sn == 0 {
			return fmt.Errorf("%w: consistency proof contains excess nodes", ErrIntegrityViolation)
		}
		if fn&1 == 1 || fn == sn {
			fr = MerkleNodeHash(c, fr)
			sr = MerkleNodeHash(c, sr)
			for fn&1 == 0 && fn != 0 {
				fn >>= 1
				sn >>= 1
			}
		} else {
			sr = MerkleNodeHash(sr, c)
		}
		fn >>= 1
		sn >>= 1
	}

	if sn != 0 {
		return fmt.Errorf("%w: consistency proof truncated", ErrIntegrityViolation)
	}
	if fr != firstRoot || sr != secondRoot {
		return fmt.Errorf("%w: consistency proof root verification failed", ErrIntegrityViolation)
	}
	return nil
}

const maxStrictJSONDepth = 128

var (
	allowedAuditProofBundleKeys = map[string]struct{}{
		"proof_version":       {},
		"tenant_id":           {},
		"up_to_seq":           {},
		"head_hash":           {},
		"merkle_root":         {},
		"entry":               {},
		"entry_committed_ns":  {},
		"entry_metadata_json": {},
		"inclusion_proof":     {},
		"anchor_seq":          {},
		"anchor_merkle_root":  {},
		"consistency_proof":   {},
	}
	allowedAuditJournalEntryKeys = map[string]struct{}{
		"entry_id":        {},
		"tenant_id":       {},
		"seq":             {},
		"entry_type":      {},
		"idempotency_key": {},
		"hold_id":         {},
		"currency":        {},
		"legs":            {},
		"metadata":        {},
		"effective_at":    {},
		"prev_hash":       {},
		"entry_hash":      {},
		"committed_at":    {},
		"replayed":        {},
	}
	allowedAuditLegKeys = map[string]struct{}{
		"account_id":   {},
		"direction":    {},
		"amount_minor": {},
	}
	allowedMerkleProofStepKeys = map[string]struct{}{
		"sibling_hash": {},
		"position":     {},
	}
)

func canonicalFoldRune(r rune) rune {
	minR := r
	for next := unicode.SimpleFold(r); next != r; next = unicode.SimpleFold(next) {
		if next < minR {
			minR = next
		}
	}
	return minR
}

func canonicalFoldKey(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		b.WriteRune(canonicalFoldRune(r))
	}
	return b.String()
}

// ValidateNoDuplicateJSONKeys verifies that raw is a single valid JSON value with no duplicate
// or case/Unicode-folded duplicate object keys at any nesting depth.
func ValidateNoDuplicateJSONKeys(raw []byte) error {
	_, err := decodeJSONStrictNoDupKeys(raw)
	return err
}

func decodeJSONStrictNoDupKeys(raw []byte) (any, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	val, err := parseStrictJSONValue(dec, 0)
	if err != nil {
		return nil, err
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("trailing JSON tokens")
	}
	return val, nil
}

func parseStrictJSONValue(dec *json.Decoder, depth int) (any, error) {
	if depth > maxStrictJSONDepth {
		return nil, fmt.Errorf("JSON nesting depth exceeds limit")
	}
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	switch d := tok.(type) {
	case json.Delim:
		switch d {
		case '{':
			obj := make(map[string]any)
			folded := make(map[string]string)
			for dec.More() {
				kTok, err := dec.Token()
				if err != nil {
					return nil, err
				}
				key, ok := kTok.(string)
				if !ok {
					return nil, fmt.Errorf("expected JSON object key string")
				}
				if _, dup := obj[key]; dup {
					return nil, fmt.Errorf("duplicate JSON object key %q", key)
				}
				fk := canonicalFoldKey(key)
				if prevKey, foldDup := folded[fk]; foldDup {
					return nil, fmt.Errorf("case-colliding JSON object keys %q and %q", prevKey, key)
				}
				v, err := parseStrictJSONValue(dec, depth+1)
				if err != nil {
					return nil, err
				}
				obj[key] = v
				folded[fk] = key
			}
			endTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
				return nil, fmt.Errorf("expected closing object delimiter")
			}
			return obj, nil
		case '[':
			arr := make([]any, 0)
			for dec.More() {
				v, err := parseStrictJSONValue(dec, depth+1)
				if err != nil {
					return nil, err
				}
				arr = append(arr, v)
			}
			endTok, err := dec.Token()
			if err != nil {
				return nil, err
			}
			if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
				return nil, fmt.Errorf("expected closing array delimiter")
			}
			return arr, nil
		default:
			return nil, fmt.Errorf("unexpected JSON delimiter %q", d)
		}
	case nil, bool, string, json.Number:
		return d, nil
	default:
		return nil, fmt.Errorf("unexpected JSON token type %T", tok)
	}
}

func parseStrictRawObject(raw []byte, allowed map[string]struct{}, ctxName string) (map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid %s JSON: %v", ErrIntegrityViolation, ctxName, err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, fmt.Errorf("%w: %s must be a JSON object", ErrIntegrityViolation, ctxName)
	}
	fields := make(map[string]json.RawMessage)
	for dec.More() {
		kTok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("%w: invalid key in %s: %v", ErrIntegrityViolation, ctxName, err)
		}
		key, ok := kTok.(string)
		if !ok {
			return nil, fmt.Errorf("%w: non-string key in %s", ErrIntegrityViolation, ctxName)
		}
		if _, allowedKey := allowed[key]; !allowedKey {
			return nil, fmt.Errorf("%w: unexpected or non-canonical JSON key %q in %s", ErrIntegrityViolation, key, ctxName)
		}
		if _, dup := fields[key]; dup {
			return nil, fmt.Errorf("%w: duplicate JSON key %q in %s", ErrIntegrityViolation, key, ctxName)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, fmt.Errorf("%w: malformed value for %s.%s: %v", ErrIntegrityViolation, ctxName, key, err)
		}
		fields[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: unterminated %s JSON object: %v", ErrIntegrityViolation, ctxName, err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != '}' {
		return nil, fmt.Errorf("%w: expected closing object delimiter for %s", ErrIntegrityViolation, ctxName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, ctxName)
	}
	return fields, nil
}

func parseStrictArrayElements(raw []byte, ctxName string) ([]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: invalid %s JSON: %v", ErrIntegrityViolation, ctxName, err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '[' {
		return nil, fmt.Errorf("%w: %s must be a JSON array", ErrIntegrityViolation, ctxName)
	}
	elems := make([]json.RawMessage, 0)
	for dec.More() {
		var elem json.RawMessage
		if err := dec.Decode(&elem); err != nil {
			return nil, fmt.Errorf("%w: malformed element in %s: %v", ErrIntegrityViolation, ctxName, err)
		}
		elems = append(elems, elem)
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, fmt.Errorf("%w: unterminated %s JSON array: %v", ErrIntegrityViolation, ctxName, err)
	}
	if endDelim, ok := endTok.(json.Delim); !ok || endDelim != ']' {
		return nil, fmt.Errorf("%w: expected closing array delimiter for %s", ErrIntegrityViolation, ctxName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, ctxName)
	}
	return elems, nil
}

func decodeExactString(raw json.RawMessage, fieldName string) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return "", fmt.Errorf("%w: invalid string for %s: %v", ErrIntegrityViolation, fieldName, err)
	}
	s, ok := tok.(string)
	if !ok {
		return "", fmt.Errorf("%w: %s must be a JSON string", ErrIntegrityViolation, fieldName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return "", fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, fieldName)
	}
	return s, nil
}

func decodeExactBool(raw json.RawMessage, fieldName string) (bool, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	tok, err := dec.Token()
	if err != nil {
		return false, fmt.Errorf("%w: invalid boolean for %s: %v", ErrIntegrityViolation, fieldName, err)
	}
	b, ok := tok.(bool)
	if !ok {
		return false, fmt.Errorf("%w: %s must be a JSON boolean", ErrIntegrityViolation, fieldName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return false, fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, fieldName)
	}
	return b, nil
}

func decodeExactInt64(raw json.RawMessage, fieldName string) (int64, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return 0, fmt.Errorf("%w: invalid integer for %s: %v", ErrIntegrityViolation, fieldName, err)
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%w: %s must be a JSON integer", ErrIntegrityViolation, fieldName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return 0, fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, fieldName)
	}
	v, err := strconv.ParseInt(num.String(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be a base-10 int64: %v", ErrIntegrityViolation, fieldName, err)
	}
	return v, nil
}

func decodeExactUint64(raw json.RawMessage, fieldName string) (uint64, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	tok, err := dec.Token()
	if err != nil {
		return 0, fmt.Errorf("%w: invalid unsigned integer for %s: %v", ErrIntegrityViolation, fieldName, err)
	}
	num, ok := tok.(json.Number)
	if !ok {
		return 0, fmt.Errorf("%w: %s must be a JSON unsigned integer", ErrIntegrityViolation, fieldName)
	}
	if _, err := dec.Token(); err != io.EOF {
		return 0, fmt.Errorf("%w: trailing JSON tokens in %s", ErrIntegrityViolation, fieldName)
	}
	v, err := strconv.ParseUint(num.String(), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: %s must be a base-10 uint64: %v", ErrIntegrityViolation, fieldName, err)
	}
	return v, nil
}

func decodeExactTime(raw json.RawMessage, fieldName string) (time.Time, error) {
	s, err := decodeExactString(raw, fieldName)
	if err != nil {
		return time.Time{}, err
	}
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%w: %s must be an RFC3339 timestamp: %v", ErrIntegrityViolation, fieldName, err)
	}
	return ts, nil
}

func decodeExactSide(raw json.RawMessage, fieldName string) (Side, error) {
	s, err := decodeExactString(raw, fieldName)
	if err != nil {
		return 0, err
	}
	switch s {
	case "debit":
		return Debit, nil
	case "credit":
		return Credit, nil
	default:
		return 0, fmt.Errorf("%w: %s must be exact \"debit\" or \"credit\", got %q", ErrIntegrityViolation, fieldName, s)
	}
}

func decodeStrictLegs(raw json.RawMessage) ([]Leg, error) {
	elems, err := parseStrictArrayElements(raw, "entry.legs")
	if err != nil {
		return nil, err
	}
	if elems == nil {
		return nil, nil
	}
	legs := make([]Leg, len(elems))
	for i, elem := range elems {
		ctxName := fmt.Sprintf("entry.legs[%d]", i)
		fields, err := parseStrictRawObject(elem, allowedAuditLegKeys, ctxName)
		if err != nil {
			return nil, err
		}
		var leg Leg
		if v, ok := fields["account_id"]; ok {
			if leg.AccountID, err = decodeExactString(v, ctxName+".account_id"); err != nil {
				return nil, err
			}
		}
		if v, ok := fields["direction"]; ok {
			if leg.Direction, err = decodeExactSide(v, ctxName+".direction"); err != nil {
				return nil, err
			}
		}
		if v, ok := fields["amount_minor"]; ok {
			if leg.AmountMinor, err = decodeExactInt64(v, ctxName+".amount_minor"); err != nil {
				return nil, err
			}
		}
		legs[i] = leg
	}
	return legs, nil
}

func decodeStrictProofSteps(raw json.RawMessage) ([]MerkleProofStep, error) {
	elems, err := parseStrictArrayElements(raw, "inclusion_proof")
	if err != nil {
		return nil, err
	}
	if elems == nil {
		return nil, nil
	}
	steps := make([]MerkleProofStep, len(elems))
	for i, elem := range elems {
		ctxName := fmt.Sprintf("inclusion_proof[%d]", i)
		fields, err := parseStrictRawObject(elem, allowedMerkleProofStepKeys, ctxName)
		if err != nil {
			return nil, err
		}
		var step MerkleProofStep
		if v, ok := fields["sibling_hash"]; ok {
			if step.SiblingHash, err = decodeExactString(v, ctxName+".sibling_hash"); err != nil {
				return nil, err
			}
		}
		if v, ok := fields["position"]; ok {
			if step.Position, err = decodeExactString(v, ctxName+".position"); err != nil {
				return nil, err
			}
		}
		steps[i] = step
	}
	return steps, nil
}

func decodeStrictStringSlice(raw json.RawMessage, ctxName string) ([]string, error) {
	elems, err := parseStrictArrayElements(raw, ctxName)
	if err != nil {
		return nil, err
	}
	if elems == nil {
		return nil, nil
	}
	out := make([]string, len(elems))
	for i, elem := range elems {
		s, err := decodeExactString(elem, fmt.Sprintf("%s[%d]", ctxName, i))
		if err != nil {
			return nil, err
		}
		out[i] = s
	}
	return out, nil
}

func decodeStrictJournalEntry(raw json.RawMessage) (JournalEntry, error) {
	fields, err := parseStrictRawObject(raw, allowedAuditJournalEntryKeys, "entry")
	if err != nil {
		return JournalEntry{}, err
	}
	var entry JournalEntry
	if v, ok := fields["entry_id"]; ok {
		if entry.EntryID, err = decodeExactString(v, "entry.entry_id"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["tenant_id"]; ok {
		if entry.TenantID, err = decodeExactString(v, "entry.tenant_id"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["seq"]; ok {
		if entry.Seq, err = decodeExactUint64(v, "entry.seq"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["entry_type"]; ok {
		if entry.EntryType, err = decodeExactString(v, "entry.entry_type"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["idempotency_key"]; ok {
		if entry.IdempotencyKey, err = decodeExactString(v, "entry.idempotency_key"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["hold_id"]; ok {
		if entry.HoldID, err = decodeExactString(v, "entry.hold_id"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["currency"]; ok {
		if entry.Currency, err = decodeExactString(v, "entry.currency"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["legs"]; ok {
		if entry.Legs, err = decodeStrictLegs(v); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["metadata"]; ok {
		if _, err := decodeJSONStrictNoDupKeys(v); err != nil {
			return JournalEntry{}, fmt.Errorf("%w: invalid entry.metadata: %v", ErrIntegrityViolation, err)
		}
		trimmed := bytes.TrimSpace(v)
		entry.MetadataJSON = append(json.RawMessage(nil), trimmed...)
	}
	if v, ok := fields["effective_at"]; ok {
		if !bytes.Equal(bytes.TrimSpace(v), []byte("null")) {
			ts, err := decodeExactTime(v, "entry.effective_at")
			if err != nil {
				return JournalEntry{}, err
			}
			entry.EffectiveAt = &ts
		}
	}
	if v, ok := fields["prev_hash"]; ok {
		if entry.PrevHash, err = decodeExactString(v, "entry.prev_hash"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["entry_hash"]; ok {
		if entry.EntryHash, err = decodeExactString(v, "entry.entry_hash"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["committed_at"]; ok {
		if entry.CommittedAt, err = decodeExactTime(v, "entry.committed_at"); err != nil {
			return JournalEntry{}, err
		}
	}
	if v, ok := fields["replayed"]; ok {
		if entry.Replayed, err = decodeExactBool(v, "entry.replayed"); err != nil {
			return JournalEntry{}, err
		}
	}
	return entry, nil
}

// UnmarshalAuditProofBundleStrict decodes an AuditProofBundle from JSON using exact,
// byte-for-byte case-sensitive field allowlists at every structured level, rejecting unknown,
// case-variant, Unicode-folded, and duplicate keys as well as trailing tokens.
func UnmarshalAuditProofBundleStrict(raw []byte) (AuditProofBundle, error) {
	fields, err := parseStrictRawObject(raw, allowedAuditProofBundleKeys, "bundle")
	if err != nil {
		return AuditProofBundle{}, err
	}
	var bundle AuditProofBundle
	if v, ok := fields["proof_version"]; ok {
		if bundle.ProofVersion, err = decodeExactString(v, "proof_version"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["tenant_id"]; ok {
		if bundle.TenantID, err = decodeExactString(v, "tenant_id"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["up_to_seq"]; ok {
		if bundle.UpToSeq, err = decodeExactUint64(v, "up_to_seq"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["head_hash"]; ok {
		if bundle.HeadHash, err = decodeExactString(v, "head_hash"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["merkle_root"]; ok {
		if bundle.MerkleRoot, err = decodeExactString(v, "merkle_root"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	entryRaw, hasEntry := fields["entry"]
	if !hasEntry {
		return AuditProofBundle{}, fmt.Errorf("%w: missing required entry object", ErrIntegrityViolation)
	}
	if bundle.Entry, err = decodeStrictJournalEntry(entryRaw); err != nil {
		return AuditProofBundle{}, err
	}
	if v, ok := fields["entry_committed_ns"]; ok {
		if bundle.EntryCommittedNs, err = decodeExactInt64(v, "entry_committed_ns"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["entry_metadata_json"]; ok {
		if bundle.EntryMetadataJSON, err = decodeExactString(v, "entry_metadata_json"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["inclusion_proof"]; ok {
		if bundle.InclusionProof, err = decodeStrictProofSteps(v); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["anchor_seq"]; ok {
		if bundle.AnchorSeq, err = decodeExactUint64(v, "anchor_seq"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["anchor_merkle_root"]; ok {
		if bundle.AnchorMerkleRoot, err = decodeExactString(v, "anchor_merkle_root"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	if v, ok := fields["consistency_proof"]; ok {
		if bundle.ConsistencyProof, err = decodeStrictStringSlice(v, "consistency_proof"); err != nil {
			return AuditProofBundle{}, err
		}
	}
	return bundle, nil
}

// UnmarshalJSON enforces exact, case-sensitive field allowlists and duplicate-key rejection
// whenever an AuditProofBundle is decoded via encoding/json.
func (b *AuditProofBundle) UnmarshalJSON(raw []byte) error {
	decoded, err := UnmarshalAuditProofBundleStrict(raw)
	if err != nil {
		return err
	}
	*b = decoded
	return nil
}

func jsonValuesEqual(a, b any) bool {
	switch va := a.(type) {
	case nil:
		return b == nil
	case bool:
		vb, ok := b.(bool)
		return ok && va == vb
	case string:
		vb, ok := b.(string)
		return ok && va == vb
	case json.Number:
		vb, ok := b.(json.Number)
		if !ok {
			return false
		}
		if va.String() == vb.String() {
			return true
		}
		ra, okA := new(big.Rat).SetString(va.String())
		rb, okB := new(big.Rat).SetString(vb.String())
		return okA && okB && ra.Cmp(rb) == 0
	case []any:
		vb, ok := b.([]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for i := range va {
			if !jsonValuesEqual(va[i], vb[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		vb, ok := b.(map[string]any)
		if !ok || len(va) != len(vb) {
			return false
		}
		for k, valA := range va {
			valB, exists := vb[k]
			if !exists || !jsonValuesEqual(valA, valB) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// VerifyAuditProof verifies entry hash recomputation, RFC 9162 inclusion proof, and optional
// RFC 9162 consistency proof offline without database access.
func VerifyAuditProof(bundle AuditProofBundle) error {
	if bundle.ProofVersion != AuditProofVersion {
		return fmt.Errorf("%w: unsupported proof_version %q", ErrIntegrityViolation, bundle.ProofVersion)
	}
	if bundle.TenantID == "" || bundle.Entry.TenantID != bundle.TenantID {
		return fmt.Errorf("%w: bundle tenant_id mismatch", ErrIntegrityViolation)
	}
	if bundle.Entry.Seq == 0 || bundle.UpToSeq == 0 || bundle.Entry.Seq > bundle.UpToSeq {
		return fmt.Errorf("%w: invalid entry_seq=%d up_to_seq=%d", ErrIntegrityViolation, bundle.Entry.Seq, bundle.UpToSeq)
	}

	prevArr, err := decodeHex32(bundle.Entry.PrevHash)
	if err != nil {
		return fmt.Errorf("%w: invalid entry prev_hash", ErrIntegrityViolation)
	}
	entryHashArr, err := decodeHex32(bundle.Entry.EntryHash)
	if err != nil {
		return fmt.Errorf("%w: invalid entry entry_hash", ErrIntegrityViolation)
	}
	rootArr, err := decodeHex32(bundle.MerkleRoot)
	if err != nil {
		return fmt.Errorf("%w: invalid merkle_root", ErrIntegrityViolation)
	}

	if bundle.Entry.CommittedAt.IsZero() || !bundle.Entry.CommittedAt.Equal(time.Unix(0, bundle.EntryCommittedNs).UTC()) {
		return fmt.Errorf("%w: entry committed_at disagrees with entry_committed_ns", ErrIntegrityViolation)
	}

	metaBytes := []byte(bundle.EntryMetadataJSON)
	valCanon, errB := decodeJSONStrictNoDupKeys(metaBytes)
	if errB != nil {
		return fmt.Errorf("%w: invalid entry_metadata_json", ErrIntegrityViolation)
	}
	if len(bytes.TrimSpace(bundle.Entry.MetadataJSON)) > 0 {
		valEntry, errA := decodeJSONStrictNoDupKeys(bundle.Entry.MetadataJSON)
		if errA != nil || !jsonValuesEqual(valEntry, valCanon) {
			return fmt.Errorf("%w: entry metadata disagrees with entry_metadata_json", ErrIntegrityViolation)
		}
	} else if m, ok := valCanon.(map[string]any); !ok || len(m) > 0 {
		return fmt.Errorf("%w: entry metadata missing for non-empty entry_metadata_json", ErrIntegrityViolation)
	}

	effNs, hasEff, effErr := ParseEffectiveAtMetadata(metaBytes)
	if hasEff && effErr == nil {
		if bundle.Entry.EffectiveAt == nil || bundle.Entry.EffectiveAt.IsZero() || !bundle.Entry.EffectiveAt.Equal(time.Unix(0, effNs).UTC()) {
			return fmt.Errorf("%w: entry effective_at disagrees with hash-committed _effective_at metadata", ErrIntegrityViolation)
		}
	} else if bundle.Entry.EffectiveAt != nil {
		return fmt.Errorf("%w: entry effective_at present without matching hash-committed _effective_at metadata", ErrIntegrityViolation)
	}

	recomputed := ComputeEntryHash(
		bundle.Entry.Seq,
		prevArr,
		bundle.Entry.EntryID,
		bundle.Entry.EntryType,
		bundle.Entry.TenantID,
		bundle.Entry.IdempotencyKey,
		bundle.Entry.HoldID,
		bundle.Entry.Currency,
		bundle.EntryCommittedNs,
		metaBytes,
		bundle.Entry.Legs,
	)
	if recomputed != entryHashArr {
		return fmt.Errorf("%w: recomputed entry_hash does not match bundle entry_hash", ErrIntegrityViolation)
	}

	if err := VerifyMerkleInclusionProof(entryHashArr, bundle.Entry.Seq-1, bundle.UpToSeq, bundle.InclusionProof, rootArr); err != nil {
		return err
	}

	if bundle.AnchorSeq > 0 {
		anchorArr, err := decodeHex32(bundle.AnchorMerkleRoot)
		if err != nil {
			return fmt.Errorf("%w: invalid anchor_merkle_root", ErrIntegrityViolation)
		}
		if err := VerifyMerkleConsistencyProof(bundle.AnchorSeq, bundle.UpToSeq, anchorArr, rootArr, bundle.ConsistencyProof); err != nil {
			return err
		}
	} else if bundle.AnchorMerkleRoot != "" || len(bundle.ConsistencyProof) > 0 {
		return fmt.Errorf("%w: consistency proof fields present with anchor_seq=0", ErrIntegrityViolation)
	}

	return nil
}

// VerifyAuditProofAnchored verifies cryptographic consistency and checks whether out-of-band
// trusted Merkle roots anchor bundle.Entry.Seq.
func VerifyAuditProofAnchored(bundle AuditProofBundle, opts AnchorVerifyOptions) (ProofVerificationResult, error) {
	base := ProofVerificationResult{
		TenantID:   bundle.TenantID,
		EntrySeq:   bundle.Entry.Seq,
		UpToSeq:    bundle.UpToSeq,
		MerkleRoot: bundle.MerkleRoot,
		AnchorSeq:  bundle.AnchorSeq,
	}
	if err := VerifyAuditProof(bundle); err != nil {
		base.Status = "INVALID"
		base.Error = err.Error()
		return base, err
	}

	base.SelfConsistent = true
	anchored := false

	expectRoot := strings.TrimSpace(opts.ExpectRoot)
	if expectRoot != "" {
		if _, err := decodeHex32(expectRoot); err != nil || !strings.EqualFold(bundle.MerkleRoot, expectRoot) {
			err := fmt.Errorf("%w: bundle merkle_root %s does not match expected root %s", ErrIntegrityViolation, bundle.MerkleRoot, expectRoot)
			base.Status = "INVALID"
			base.Error = err.Error()
			return base, err
		}
		anchored = true
	}

	if opts.ExpectAnchorSeq > 0 && bundle.AnchorSeq != opts.ExpectAnchorSeq {
		err := fmt.Errorf("%w: bundle anchor_seq=%d does not match expected anchor_seq=%d", ErrIntegrityViolation, bundle.AnchorSeq, opts.ExpectAnchorSeq)
		base.Status = "INVALID"
		base.Error = err.Error()
		return base, err
	}

	expectAnchor := strings.TrimSpace(opts.ExpectAnchorRoot)
	if expectAnchor != "" {
		if bundle.AnchorSeq == 0 {
			err := fmt.Errorf("%w: expected anchor root provided but bundle has no consistency anchor", ErrIntegrityViolation)
			base.Status = "INVALID"
			base.Error = err.Error()
			return base, err
		}
		if _, err := decodeHex32(expectAnchor); err != nil || !strings.EqualFold(bundle.AnchorMerkleRoot, expectAnchor) {
			err := fmt.Errorf("%w: bundle anchor_merkle_root %s does not match expected anchor root %s", ErrIntegrityViolation, bundle.AnchorMerkleRoot, expectAnchor)
			base.Status = "INVALID"
			base.Error = err.Error()
			return base, err
		}
		// An earlier anchor root at AnchorSeq cryptographically commits only to entries 1..AnchorSeq.
		if bundle.Entry.Seq <= bundle.AnchorSeq {
			anchored = true
		}
	}

	if anchored {
		base.Verified = true
		base.Anchored = true
		base.Status = "ANCHORED"
		return base, nil
	}

	base.Verified = false
	base.Anchored = false
	base.Status = "UNANCHORED"
	return base, nil
}
