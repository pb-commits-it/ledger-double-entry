package ledger

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func makeTestEntryHashes(n int) [][32]byte {
	out := make([][32]byte, n)
	var buf [8]byte
	for i := 0; i < n; i++ {
		binary.BigEndian.PutUint64(buf[:], uint64(i+1))
		out[i] = sha256.Sum256(buf[:])
	}
	return out
}

func TestRFC9162MerkleInclusionConsistencyAndStreamingParity(t *testing.T) {
	t.Parallel()

	// Empty tree root = SHA256("").
	emptyWant := sha256.Sum256(nil)
	if got := ComputeMerkleRoot(nil); got != emptyWant {
		t.Fatalf("empty root mismatch: got %x want %x", got, emptyWant)
	}
	emptyRec := NewChainAuditor("t_empty", 0, [32]byte{}).Receipt()
	if emptyRec.MerkleRoot != hex.EncodeToString(emptyWant[:]) {
		t.Fatalf("empty ChainAuditor MerkleRoot mismatch: got %s want %x", emptyRec.MerkleRoot, emptyWant)
	}

	const maxN = 65
	allHashes := makeTestEntryHashes(maxN)
	roots := make([][32]byte, maxN+1)
	roots[0] = emptyWant

	// Verify streaming root matches recursive RFC 6962 root for n = 1..65,
	// plus exhaustive inclusion proofs for every leaf 0..n-1.
	for n := 1; n <= maxN; n++ {
		sub := allHashes[:n]
		streamRoot := ComputeMerkleRoot(sub)
		recRoot := computeMerkleSubtree(sub)
		if streamRoot != recRoot {
			t.Fatalf("n=%d: streaming root %x != recursive root %x", n, streamRoot, recRoot)
		}
		roots[n] = streamRoot

		for idx := uint64(0); idx < uint64(n); idx++ {
			proof, err := BuildMerkleInclusionProof(sub, idx)
			if err != nil {
				t.Fatalf("n=%d idx=%d BuildMerkleInclusionProof: %v", n, idx, err)
			}
			if err := VerifyMerkleInclusionProof(sub[idx], idx, uint64(n), proof, streamRoot); err != nil {
				t.Fatalf("n=%d idx=%d VerifyMerkleInclusionProof: %v", n, idx, err)
			}
		}
	}

	// Exhaustive consistency proofs for all 1 <= m <= n <= 65.
	for n := 1; n <= maxN; n++ {
		sub := allHashes[:n]
		for m := 1; m <= n; m++ {
			cp, err := BuildMerkleConsistencyProof(sub, uint64(m))
			if err != nil {
				t.Fatalf("m=%d n=%d BuildMerkleConsistencyProof: %v", m, n, err)
			}
			if err := VerifyMerkleConsistencyProof(uint64(m), uint64(n), roots[m], roots[n], cp); err != nil {
				t.Fatalf("m=%d n=%d VerifyMerkleConsistencyProof: %v", m, n, err)
			}
		}
	}

	// Verify ChainAuditor streaming MerkleRoot equals ComputeMerkleRoot across a real 25-entry hash chain.
	const chainLen = 25
	var prev [32]byte
	chainHashes := make([][32]byte, 0, chainLen)
	type builtEntry struct {
		seq  uint64
		id   string
		idem string
		ns   int64
		prev [32]byte
		hash [32]byte
		legs []Leg
	}
	built := make([]builtEntry, 0, chainLen)
	for seq := uint64(1); seq <= chainLen; seq++ {
		idem := fmt.Sprintf("k-%d", seq)
		id := DeterministicID("jrn", "t_m", idem)
		legs := []Leg{
			{AccountID: "acct_a", Direction: Debit, AmountMinor: 100},
			{AccountID: "acct_b", Direction: Credit, AmountMinor: 100},
		}
		ns := int64(1_700_000_000_000_000_000) + int64(seq)*1000
		h := ComputeEntryHash(seq, prev, id, EntryTransfer, "t_m", idem, "", "USD", ns, []byte("{}"), legs)
		built = append(built, builtEntry{seq: seq, id: id, idem: idem, ns: ns, prev: prev, hash: h, legs: legs})
		chainHashes = append(chainHashes, h)
		prev = h
	}
	aud := NewChainAuditor("t_m", chainLen, prev)
	for _, b := range built {
		if err := aud.FeedEntry(b.seq, b.id, EntryTransfer, b.idem, "", "USD", b.ns, []byte("{}"), b.prev[:], b.hash[:], b.legs); err != nil {
			t.Fatalf("FeedEntry(%d): %v", b.seq, err)
		}
	}
	wantChainRoot := ComputeMerkleRoot(chainHashes)
	if got := aud.Receipt().MerkleRoot; got != hex.EncodeToString(wantChainRoot[:]) {
		t.Fatalf("ChainAuditor MerkleRoot=%s want=%x", got, wantChainRoot)
	}
}

func TestMerkleTamperLengthAnchoringAndPrettyPrintJQSafety(t *testing.T) {
	t.Parallel()

	// Build a realistic 10-entry chain with metadata containing HTML-escaped chars (<, >) and integers
	// so jq re-encoding behavior is exercised.
	const n = 10
	var prev [32]byte
	hashes := make([][32]byte, n)
	var targetEntry JournalEntry
	var targetNs int64
	targetMeta := `{"memo":"a\u003cb\u003ec","qty":1000000}`
	const targetSeq = 4

	for seq := uint64(1); seq <= n; seq++ {
		idem := fmt.Sprintf("idem-%d", seq)
		id := DeterministicID("jrn", "t_jq", idem)
		legs := []Leg{
			{AccountID: "acct_src", Direction: Debit, AmountMinor: int64(seq * 100)},
			{AccountID: "acct_dst", Direction: Credit, AmountMinor: int64(seq * 100)},
		}
		meta := "{}"
		if seq == targetSeq {
			meta = targetMeta
		}
		ns := int64(1_700_000_000_000_000_000) + int64(seq)*1000
		h := ComputeEntryHash(seq, prev, id, EntryTransfer, "t_jq", idem, "", "USD", ns, []byte(meta), legs)
		hashes[seq-1] = h
		if seq == targetSeq {
			targetNs = ns
			targetEntry = JournalEntry{
				EntryID:        id,
				TenantID:       "t_jq",
				Seq:            seq,
				EntryType:      EntryTransfer,
				IdempotencyKey: idem,
				Currency:       "USD",
				Legs:           legs,
				MetadataJSON:   json.RawMessage(meta),
				PrevHash:       hex.EncodeToString(prev[:]),
				EntryHash:      hex.EncodeToString(h[:]),
				CommittedAt:    time.Unix(0, ns).UTC(),
			}
		}
		prev = h
	}

	root := ComputeMerkleRoot(hashes)
	anchorSeq := uint64(6)
	anchorRoot := ComputeMerkleRoot(hashes[:anchorSeq])
	incProof, err := BuildMerkleInclusionProof(hashes, targetSeq-1)
	if err != nil {
		t.Fatalf("BuildMerkleInclusionProof: %v", err)
	}
	consProof, err := BuildMerkleConsistencyProof(hashes, anchorSeq)
	if err != nil {
		t.Fatalf("BuildMerkleConsistencyProof: %v", err)
	}

	bundle := AuditProofBundle{
		ProofVersion:      AuditProofVersion,
		TenantID:          "t_jq",
		UpToSeq:           n,
		HeadHash:          hex.EncodeToString(hashes[n-1][:]),
		MerkleRoot:        hex.EncodeToString(root[:]),
		Entry:             targetEntry,
		EntryCommittedNs:  targetNs,
		EntryMetadataJSON: targetMeta,
		InclusionProof:    incProof,
		AnchorSeq:         anchorSeq,
		AnchorMerkleRoot:  hex.EncodeToString(anchorRoot[:]),
		ConsistencyProof:  consProof,
	}

	// Pretty-print with MarshalIndent + simulate jq unescaping \u003c/\u003e and reformatting number in Entry.MetadataJSON.
	prettyBytes, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	var roundTripped AuditProofBundle
	if err := json.Unmarshal(prettyBytes, &roundTripped); err != nil {
		t.Fatalf("Unmarshal pretty: %v", err)
	}
	roundTripped.Entry.MetadataJSON = json.RawMessage(`{ "memo" : "a<b>c", "qty": 1e6 }`)
	if err := VerifyAuditProof(roundTripped); err != nil {
		t.Fatalf("expected jq-reformatted bundle to verify cleanly, got %v", err)
	}

	// Genuine metadata value mismatch must fail.
	badMeta := roundTripped
	badMeta.Entry.MetadataJSON = json.RawMessage(`{"memo":"forged","qty":1000000}`)
	if err := VerifyAuditProof(badMeta); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on metadata value mismatch, got %v", err)
	}

	// 1-bit flip in leaf hash.
	badLeaf := hashes[targetSeq-1]
	badLeaf[0] ^= 0x01
	if err := VerifyMerkleInclusionProof(badLeaf, targetSeq-1, n, incProof, root); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on leaf bit flip, got %v", err)
	}

	// 1-bit flip in sibling hash.
	badSib := append([]MerkleProofStep(nil), incProof...)
	rawSib, _ := hex.DecodeString(badSib[0].SiblingHash)
	rawSib[0] ^= 0x01
	badSib[0].SiblingHash = hex.EncodeToString(rawSib)
	if err := VerifyMerkleInclusionProof(hashes[targetSeq-1], targetSeq-1, n, badSib, root); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on sibling bit flip, got %v", err)
	}

	// Advisory Position tampered.
	badPos := append([]MerkleProofStep(nil), incProof...)
	if badPos[0].Position == "left" {
		badPos[0].Position = "right"
	} else {
		badPos[0].Position = "left"
	}
	if err := VerifyMerkleInclusionProof(hashes[targetSeq-1], targetSeq-1, n, badPos, root); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on advisory position tamper, got %v", err)
	}

	// Truncated and padded inclusion proof length rejected.
	if err := VerifyMerkleInclusionProof(hashes[targetSeq-1], targetSeq-1, n, incProof[:len(incProof)-1], root); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on truncated inclusion proof, got %v", err)
	}
	padded := append(append([]MerkleProofStep(nil), incProof...), incProof[0])
	if err := VerifyMerkleInclusionProof(hashes[targetSeq-1], targetSeq-1, n, padded, root); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on padded inclusion proof, got %v", err)
	}

	// Truncated and padded consistency proof length rejected.
	if err := VerifyMerkleConsistencyProof(anchorSeq, n, anchorRoot, root, consProof[:len(consProof)-1]); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on truncated consistency proof, got %v", err)
	}
	paddedCons := append(append([]string(nil), consProof...), consProof[0])
	if err := VerifyMerkleConsistencyProof(anchorSeq, n, anchorRoot, root, paddedCons); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on padded consistency proof, got %v", err)
	}

	// Mutated Entry.Legs rejected.
	badLegs := bundle
	badLegs.Entry.Legs = append([]Leg(nil), bundle.Entry.Legs...)
	badLegs.Entry.Legs[0].AmountMinor++
	if err := VerifyAuditProof(badLegs); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on mutated Entry.Legs, got %v", err)
	}

	// Mutated AnchorMerkleRoot rejected.
	badAnchor := bundle
	badAnchor.AnchorMerkleRoot = strings.Repeat("a", 64)
	if err := VerifyAuditProof(badAnchor); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on mutated AnchorMerkleRoot, got %v", err)
	}

	// Anchored verification rules:
	// 1. No expected root -> SelfConsistent=true, Anchored=false, Status=UNANCHORED.
	resUnanchored, err := VerifyAuditProofAnchored(bundle, AnchorVerifyOptions{})
	if err != nil || !resUnanchored.SelfConsistent || resUnanchored.Anchored || resUnanchored.Verified || resUnanchored.Status != "UNANCHORED" {
		t.Fatalf("unexpected unanchored result: %+v err=%v", resUnanchored, err)
	}
	// 2. ExpectAnchorRoot matches AND entry.Seq (4) <= anchor_seq (6) -> Anchored=true.
	resAncCovered, err := VerifyAuditProofAnchored(bundle, AnchorVerifyOptions{
		ExpectAnchorRoot: hex.EncodeToString(anchorRoot[:]),
		ExpectAnchorSeq:  anchorSeq,
	})
	if err != nil || !resAncCovered.Anchored || !resAncCovered.Verified || resAncCovered.Status != "ANCHORED" {
		t.Fatalf("expected entry seq=4 <= anchor=6 to be ANCHORED, got %+v err=%v", resAncCovered, err)
	}
	// 3. Entry at seq=8 > anchor_seq=6 with ONLY ExpectAnchorRoot -> SelfConsistent=true, Anchored=false!
	inc8, _ := BuildMerkleInclusionProof(hashes, 7)
	id8 := DeterministicID("jrn", "t_jq", "idem-8")
	ns8 := int64(1_700_000_000_000_000_000) + int64(8)*1000
	bundle8 := AuditProofBundle{
		ProofVersion: AuditProofVersion,
		TenantID:     "t_jq",
		UpToSeq:      n,
		HeadHash:     hex.EncodeToString(hashes[n-1][:]),
		MerkleRoot:   hex.EncodeToString(root[:]),
		Entry: JournalEntry{
			EntryID: id8, TenantID: "t_jq", Seq: 8, EntryType: EntryTransfer, IdempotencyKey: "idem-8", Currency: "USD",
			Legs: []Leg{
				{AccountID: "acct_src", Direction: Debit, AmountMinor: 800},
				{AccountID: "acct_dst", Direction: Credit, AmountMinor: 800},
			},
			MetadataJSON: json.RawMessage("{}"),
			PrevHash:     hex.EncodeToString(hashes[6][:]),
			EntryHash:    hex.EncodeToString(hashes[7][:]),
			CommittedAt:  time.Unix(0, ns8).UTC(),
		},
		EntryCommittedNs:  ns8,
		EntryMetadataJSON: "{}",
		InclusionProof:    inc8,
		AnchorSeq:         anchorSeq,
		AnchorMerkleRoot:  hex.EncodeToString(anchorRoot[:]),
		ConsistencyProof:  consProof,
	}
	resAncUncovered, err := VerifyAuditProofAnchored(bundle8, AnchorVerifyOptions{
		ExpectAnchorRoot: hex.EncodeToString(anchorRoot[:]),
	})
	if err != nil || !resAncUncovered.SelfConsistent || resAncUncovered.Anchored || resAncUncovered.Verified || resAncUncovered.Status != "UNANCHORED" {
		t.Fatalf("expected entry seq=8 > anchor=6 with only ExpectAnchorRoot to be UNANCHORED, got %+v err=%v", resAncUncovered, err)
	}
	// With ExpectRoot matching MerkleRoot, entry seq=8 IS anchored.
	resRootCovered, err := VerifyAuditProofAnchored(bundle8, AnchorVerifyOptions{
		ExpectRoot: hex.EncodeToString(root[:]),
	})
	if err != nil || !resRootCovered.Anchored || !resRootCovered.Verified || resRootCovered.Status != "ANCHORED" {
		t.Fatalf("expected entry seq=8 with ExpectRoot to be ANCHORED, got %+v err=%v", resRootCovered, err)
	}
}

func TestVerifyAuditProofTimestampBindingAndDuplicateJSONKeys(t *testing.T) {
	t.Parallel()

	effTime := time.Date(2026, 6, 30, 12, 0, 0, 0, time.UTC)
	effMeta, err := EmbedEffectiveAtMetadata([]byte(`{"memo":"period_cutoff","qty":1000}`), effTime)
	if err != nil {
		t.Fatalf("EmbedEffectiveAtMetadata: %v", err)
	}

	const n = 4
	var prev [32]byte
	hashes := make([][32]byte, n)
	var plainBundle, effBundle AuditProofBundle

	for seq := uint64(1); seq <= n; seq++ {
		idem := fmt.Sprintf("ts-idem-%d", seq)
		id := DeterministicID("jrn", "t_ts", idem)
		legs := []Leg{
			{AccountID: "acct_src", Direction: Debit, AmountMinor: 500},
			{AccountID: "acct_dst", Direction: Credit, AmountMinor: 500},
		}
		meta := []byte("{}")
		var effPtr *time.Time
		if seq == 3 {
			meta = effMeta
			e := effTime
			effPtr = &e
		}
		ns := int64(1_780_000_000_000_000_000) + int64(seq)*1_000_000
		h := ComputeEntryHash(seq, prev, id, EntryTransfer, "t_ts", idem, "", "USD", ns, meta, legs)
		hashes[seq-1] = h

		entry := JournalEntry{
			EntryID:        id,
			TenantID:       "t_ts",
			Seq:            seq,
			EntryType:      EntryTransfer,
			IdempotencyKey: idem,
			Currency:       "USD",
			Legs:           legs,
			MetadataJSON:   json.RawMessage(append([]byte(nil), meta...)),
			EffectiveAt:    effPtr,
			PrevHash:       hex.EncodeToString(prev[:]),
			EntryHash:      hex.EncodeToString(h[:]),
			CommittedAt:    time.Unix(0, ns).UTC(),
		}
		if seq == 2 {
			plainBundle = AuditProofBundle{
				ProofVersion:      AuditProofVersion,
				TenantID:          "t_ts",
				UpToSeq:           n,
				Entry:             entry,
				EntryCommittedNs:  ns,
				EntryMetadataJSON: string(meta),
			}
		}
		if seq == 3 {
			effBundle = AuditProofBundle{
				ProofVersion:      AuditProofVersion,
				TenantID:          "t_ts",
				UpToSeq:           n,
				Entry:             entry,
				EntryCommittedNs:  ns,
				EntryMetadataJSON: string(meta),
			}
		}
		prev = h
	}

	root := ComputeMerkleRoot(hashes)
	rootHex := hex.EncodeToString(root[:])
	headHex := hex.EncodeToString(hashes[n-1][:])

	incPlain, err := BuildMerkleInclusionProof(hashes, 1)
	if err != nil {
		t.Fatalf("BuildMerkleInclusionProof plain: %v", err)
	}
	plainBundle.HeadHash = headHex
	plainBundle.MerkleRoot = rootHex
	plainBundle.InclusionProof = incPlain

	incEff, err := BuildMerkleInclusionProof(hashes, 2)
	if err != nil {
		t.Fatalf("BuildMerkleInclusionProof eff: %v", err)
	}
	effBundle.HeadHash = headHex
	effBundle.MerkleRoot = rootHex
	effBundle.InclusionProof = incEff

	// Genuine bundles verify and anchor cleanly.
	if res, err := VerifyAuditProofAnchored(plainBundle, AnchorVerifyOptions{ExpectRoot: rootHex}); err != nil || !res.Verified || res.Status != "ANCHORED" {
		t.Fatalf("genuine plain bundle failed: res=%+v err=%v", res, err)
	}
	if res, err := VerifyAuditProofAnchored(effBundle, AnchorVerifyOptions{ExpectRoot: rootHex}); err != nil || !res.Verified || res.Status != "ANCHORED" {
		t.Fatalf("genuine effective-dated bundle failed: res=%+v err=%v", res, err)
	}

	// Forged committed_at (future year, +1ns skew, and omitted zero timestamp) MUST fail closed.
	for _, tc := range []struct {
		name string
		ts   time.Time
	}{
		{name: "future_year", ts: time.Date(2031, 1, 1, 0, 0, 0, 0, time.UTC)},
		{name: "plus_one_ns", ts: effBundle.Entry.CommittedAt.Add(time.Nanosecond)},
		{name: "zero_time", ts: time.Time{}},
	} {
		tampered := effBundle
		tampered.Entry.CommittedAt = tc.ts
		res, err := VerifyAuditProofAnchored(tampered, AnchorVerifyOptions{ExpectRoot: rootHex})
		if !errors.Is(err, ErrIntegrityViolation) || res.Verified || res.Anchored || res.Status != "INVALID" {
			t.Fatalf("forged committed_at (%s) must fail closed: res=%+v err=%v", tc.name, res, err)
		}
	}

	// Forged effective_at (past date, +1ns skew, and stripped nil) on effective-dated entry MUST fail closed.
	for _, tc := range []struct {
		name string
		eff  *time.Time
	}{
		{name: "forged_past", eff: func() *time.Time { v := time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC); return &v }()},
		{name: "plus_one_ns", eff: func() *time.Time { v := effTime.Add(time.Nanosecond); return &v }()},
		{name: "stripped_nil", eff: nil},
	} {
		tampered := effBundle
		tampered.Entry.EffectiveAt = tc.eff
		res, err := VerifyAuditProofAnchored(tampered, AnchorVerifyOptions{ExpectRoot: rootHex})
		if !errors.Is(err, ErrIntegrityViolation) || res.Verified || res.Anchored || res.Status != "INVALID" {
			t.Fatalf("forged effective_at (%s) must fail closed: res=%+v err=%v", tc.name, res, err)
		}
	}

	// Spurious effective_at injected on an entry with no _effective_at metadata MUST fail closed.
	spurious := plainBundle
	injectedEff := time.Date(1999, 12, 31, 0, 0, 0, 0, time.UTC)
	spurious.Entry.EffectiveAt = &injectedEff
	if res, err := VerifyAuditProofAnchored(spurious, AnchorVerifyOptions{ExpectRoot: rootHex}); !errors.Is(err, ErrIntegrityViolation) || res.Verified || res.Status != "INVALID" {
		t.Fatalf("spurious effective_at on plain entry must fail closed: res=%+v err=%v", res, err)
	}

	// Duplicate keys in advisory entry.metadata MUST fail closed even when the last key matches genuine metadata.
	dupMeta := effBundle
	dupMeta.Entry.MetadataJSON = json.RawMessage(`{"_effective_at":"1999-12-31T00:00:00Z","_effective_at":"2026-06-30T12:00:00Z","memo":"period_cutoff","qty":1000}`)
	if err := VerifyAuditProof(dupMeta); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation on duplicate _effective_at key in entry.metadata, got %v", err)
	}

	// Stripping entry.metadata on a non-empty entry_metadata_json MUST fail closed.
	strippedMeta := effBundle
	strippedMeta.Entry.MetadataJSON = nil
	if err := VerifyAuditProof(strippedMeta); !errors.Is(err, ErrIntegrityViolation) {
		t.Fatalf("expected ErrIntegrityViolation when entry.metadata is stripped, got %v", err)
	}

	// ValidateNoDuplicateJSONKeys rejects nested duplicates while accepting genuine serialized bundles.
	rawGenuine, err := json.MarshalIndent(effBundle, "", "  ")
	if err != nil {
		t.Fatalf("MarshalIndent: %v", err)
	}
	if err := ValidateNoDuplicateJSONKeys(rawGenuine); err != nil {
		t.Fatalf("ValidateNoDuplicateJSONKeys rejected genuine bundle: %v", err)
	}
	for _, dupJSON := range []string{
		`{"a":1,"a":2}`,
		`{"a":1,"A":2}`,
		`{"legs":1,"legſ":2}`,
		`{"_effective_at":"1999-12-31T00:00:00Z","_Effective_At":"2026-06-30T12:00:00Z"}`,
		`{"outer":{"x":1,"x":1}}`,
		`{"outer":{"steps":1,"ſtepſ":2}}`,
		`{"arr":[{"k":"v1","k":"v2"}]}`,
	} {
		if err := ValidateNoDuplicateJSONKeys([]byte(dupJSON)); err == nil {
			t.Fatalf("ValidateNoDuplicateJSONKeys accepted duplicate/fold-colliding JSON %s", dupJSON)
		}
	}

	// Case-folded and Unicode-folded duplicate keys inside entry.metadata MUST fail closed.
	for _, metaCase := range []struct {
		name string
		raw  string
	}{
		{name: "folded_effective_at", raw: `{"_effective_at":"1999-12-31T00:00:00Z","_Effective_At":"2026-06-30T12:00:00Z","memo":"period_cutoff","qty":1000}`},
		{name: "folded_user_key", raw: `{"_effective_at":"2026-06-30T12:00:00Z","memo":"forged","Memo":"period_cutoff","qty":1000}`},
		{name: "unicode_long_s_key", raw: `{"_effective_at":"2026-06-30T12:00:00Z","memo":"period_cutoff","qty":1000,"steps":1,"ſtepſ":2}`},
	} {
		bad := effBundle
		bad.Entry.MetadataJSON = json.RawMessage(metaCase.raw)
		if err := VerifyAuditProof(bad); !errors.Is(err, ErrIntegrityViolation) {
			t.Fatalf("VerifyAuditProof(%s) expected ErrIntegrityViolation, got %v", metaCase.name, err)
		}
	}

	// Strict exact-key decoding accepts the genuine bundle (both direct API and json.Unmarshal)
	// and rejects every case-variant, Unicode-folded, unknown, duplicate, or trailing-token payload.
	decodedStrict, err := UnmarshalAuditProofBundleStrict(rawGenuine)
	if err != nil {
		t.Fatalf("UnmarshalAuditProofBundleStrict(genuine): %v", err)
	}
	if res, err := VerifyAuditProofAnchored(decodedStrict, AnchorVerifyOptions{ExpectRoot: rootHex}); err != nil || !res.Verified || res.Status != "ANCHORED" {
		t.Fatalf("strictly decoded genuine bundle failed: res=%+v err=%v", res, err)
	}
	var decodedViaJSON AuditProofBundle
	if err := json.Unmarshal(rawGenuine, &decodedViaJSON); err != nil {
		t.Fatalf("json.Unmarshal(genuine): %v", err)
	}

	genuineStr := string(rawGenuine)
	genuineCommittedVal := effBundle.Entry.CommittedAt.Format(time.RFC3339Nano)
	genuineEffVal := effTime.Format(time.RFC3339Nano)
	genuineLegsJSON, _ := json.Marshal(effBundle.Entry.Legs)
	forgedLegsJSON := `[{"account_id":"acct_src","direction":"debit","amount_minor":999999},{"account_id":"acct_dst","direction":"credit","amount_minor":999999}]`
	forgedMetaJSON := `{"_effective_at":"1999-12-31T00:00:00Z","memo":"forged"}`

	mustReplace := func(src, oldStr, newStr string) string {
		t.Helper()
		if !strings.Contains(src, oldStr) {
			t.Fatalf("test fixture missing substring %q", oldStr)
		}
		return strings.Replace(src, oldStr, newStr, 1)
	}

	compactRaw, err := json.Marshal(effBundle)
	if err != nil {
		t.Fatalf("json.Marshal(effBundle): %v", err)
	}
	compactStr := string(compactRaw)

	shadowCases := []struct {
		name string
		raw  string
	}{
		{
			name: "shadow_Committed_At",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"committed_at":%q`, genuineCommittedVal),
				fmt.Sprintf(`"committed_at":"2031-01-01T00:00:00Z","Committed_At":%q`, genuineCommittedVal),
			),
		},
		{
			name: "shadow_Effective_At",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"effective_at":%q`, genuineEffVal),
				fmt.Sprintf(`"effective_at":"1999-12-31T00:00:00Z","Effective_At":%q`, genuineEffVal),
			),
		},
		{
			name: "shadow_Legs",
			raw: mustReplace(compactStr,
				`"legs":`+string(genuineLegsJSON),
				`"legs":`+forgedLegsJSON+`,"Legs":`+string(genuineLegsJSON),
			),
		},
		{
			name: "shadow_unicode_long_s_legs",
			raw: mustReplace(compactStr,
				`"legs":`+string(genuineLegsJSON),
				`"legs":`+forgedLegsJSON+`,"legſ":`+string(genuineLegsJSON),
			),
		},
		{
			name: "shadow_escaped_unicode_long_s_legs",
			raw: mustReplace(compactStr,
				`"legs":`+string(genuineLegsJSON),
				`"legs":`+forgedLegsJSON+`,"leg\u017f":`+string(genuineLegsJSON),
			),
		},
		{
			name: "shadow_Metadata",
			raw: mustReplace(compactStr,
				`"metadata":`+string(effMeta),
				`"metadata":`+forgedMetaJSON+`,"Metadata":`+string(effMeta),
			),
		},
		{
			name: "shadow_all_four_display_fields",
			raw: func() string {
				s := mustReplace(compactStr,
					fmt.Sprintf(`"committed_at":%q`, genuineCommittedVal),
					fmt.Sprintf(`"committed_at":"2031-01-01T00:00:00Z","Committed_At":%q`, genuineCommittedVal),
				)
				s = mustReplace(s,
					fmt.Sprintf(`"effective_at":%q`, genuineEffVal),
					fmt.Sprintf(`"effective_at":"1999-12-31T00:00:00Z","Effective_At":%q`, genuineEffVal),
				)
				s = mustReplace(s,
					`"legs":`+string(genuineLegsJSON),
					`"legs":`+forgedLegsJSON+`,"legſ":`+string(genuineLegsJSON),
				)
				return mustReplace(s,
					`"metadata":`+string(effMeta),
					`"metadata":`+forgedMetaJSON+`,"Metadata":`+string(effMeta),
				)
			}(),
		},
		{
			name: "shadow_top_level_Merkle_Root",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"merkle_root":%q`, rootHex),
				fmt.Sprintf(`"merkle_root":"%s","Merkle_Root":%q`, strings.Repeat("0", 64), rootHex),
			),
		},
		{
			name: "unknown_top_level_Root_Hash",
			raw: mustReplace(compactStr,
				`"proof_version":"v1"`,
				`"proof_version":"v1","Root_Hash":"`+rootHex+`"`,
			),
		},
		{
			name: "shadow_leg_Amount_Minor",
			raw: mustReplace(compactStr,
				`"amount_minor":500`,
				`"amount_minor":999999,"Amount_Minor":500`,
			),
		},
		{
			name: "shadow_leg_Direction",
			raw: mustReplace(compactStr,
				`"direction":"debit"`,
				`"direction":"credit","Direction":"debit"`,
			),
		},
		{
			name: "shadow_proof_step_Sibling_Hash",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"sibling_hash":%q`, incEff[0].SiblingHash),
				fmt.Sprintf(`"sibling_hash":"%s","Sibling_Hash":%q`, strings.Repeat("f", 64), incEff[0].SiblingHash),
			),
		},
		{
			name: "shadow_proof_step_unicode_position",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"position":%q`, incEff[0].Position),
				fmt.Sprintf(`"position":"wrong","poſition":%q`, incEff[0].Position),
			),
		},
		{
			name: "non_canonical_only_Effective_At",
			raw: mustReplace(compactStr,
				fmt.Sprintf(`"effective_at":%q`, genuineEffVal),
				fmt.Sprintf(`"Effective_At":%q`, genuineEffVal),
			),
		},
		{
			name: "trailing_tokens",
			raw:  genuineStr + ` {"extra":true}`,
		},
		{
			name: "null_bundle",
			raw:  `null`,
		},
	}

	for _, sc := range shadowCases {
		if _, err := UnmarshalAuditProofBundleStrict([]byte(sc.raw)); !errors.Is(err, ErrIntegrityViolation) {
			t.Fatalf("UnmarshalAuditProofBundleStrict(%s): expected ErrIntegrityViolation, got %v", sc.name, err)
		}
		var viaJSON AuditProofBundle
		err := json.Unmarshal([]byte(sc.raw), &viaJSON)
		if sc.name == "trailing_tokens" {
			if err == nil {
				t.Fatalf("json.Unmarshal(%s): expected error on trailing tokens, got nil", sc.name)
			}
		} else if !errors.Is(err, ErrIntegrityViolation) {
			t.Fatalf("json.Unmarshal(%s): expected ErrIntegrityViolation, got %v", sc.name, err)
		}
	}
}
