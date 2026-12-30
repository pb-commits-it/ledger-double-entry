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
