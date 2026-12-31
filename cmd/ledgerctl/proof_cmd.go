package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/pb-commits-it/ledger-double-entry/pkg/ledger"
)

func runExportProof(args []string) int {
	fs := flag.NewFlagSet("export-proof", flag.ContinueOnError)
	driver := fs.String("driver", "sqlite", "sqlite | postgres")
	dsn := fs.String("dsn", "", "SQLite path or Postgres DSN")
	tenant := fs.String("tenant", "default", "Tenant ID")
	seq := fs.Uint64("seq", 0, "Target journal sequence number (>= 1)")
	upToSeq := fs.Uint64("up-to-seq", 0, "Optional tree size ceiling (defaults to current head_seq)")
	anchorSeq := fs.Uint64("anchor-seq", 0, "Optional earlier anchor sequence for consistency proof")
	outPath := fs.String("out", "", "Optional output file path (defaults to stdout)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *seq == 0 {
		fmt.Fprintln(os.Stderr, "export-proof: --seq must be >= 1")
		return 2
	}

	ctx := context.Background()
	eng, closeFn, err := openCLIEngine(ctx, *driver, *dsn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "export-proof open error: %v\n", err)
		return 1
	}
	defer closeFn()

	pitEng, ok := eng.(ledger.PointInTimeAuditEngine)
	if !ok {
		fmt.Fprintln(os.Stderr, "export-proof: storage engine does not support audit proof export")
		return 1
	}

	bundle, err := pitEng.ExportAuditProof(ctx, ledger.AuditProofRequest{
		TenantID:  *tenant,
		Seq:       *seq,
		UpToSeq:   *upToSeq,
		AnchorSeq: *anchorSeq,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "export-proof error: %v\n", err)
		return 1
	}

	pretty, err := json.MarshalIndent(bundle, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "export-proof marshal error: %v\n", err)
		return 1
	}
	pretty = append(pretty, '\n')
	if *outPath != "" {
		if err := os.WriteFile(*outPath, pretty, 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "export-proof write error: %v\n", err)
			return 1
		}
		return 0
	}
	_, _ = os.Stdout.Write(pretty)
	return 0
}

// runVerifyProof verifies an exported AuditProofBundle 100% offline with zero database access.
// Exit codes:
//   - 0: cryptographically valid and anchored (or unanchored with explicit --allow-unanchored)
//   - 1: cryptographic verification failure or trusted root mismatch
//   - 2: CLI flag or input usage error
//   - 3: cryptographically self-consistent but UNANCHORED without --allow-unanchored
func runVerifyProof(args []string) int {
	fs := flag.NewFlagSet("verify-proof", flag.ContinueOnError)
	filePath := fs.String("file", "", "Path to exported AuditProofBundle JSON file, or '-' for stdin")
	expectRoot := fs.String("expect-root", "", "Out-of-band trusted 64-hex Merkle root at bundle up_to_seq")
	expectAnchorRoot := fs.String("expect-anchor-root", "", "Out-of-band trusted 64-hex Merkle root at anchor_seq")
	expectAnchorSeq := fs.Uint64("expect-anchor-seq", 0, "Optional expected anchor_seq matching --expect-anchor-root")
	allowUnanchored := fs.Bool("allow-unanchored", false, "Permit exit 0 when proof is self-consistent without a trusted root covering entry.seq")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*filePath) == "" {
		fmt.Fprintln(os.Stderr, "verify-proof: --file is required (pass '-' for stdin)")
		return 2
	}

	var raw []byte
	var err error
	if *filePath == "-" {
		raw, err = io.ReadAll(os.Stdin)
	} else {
		raw, err = os.ReadFile(*filePath)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "verify-proof read error: %v\n", err)
		return 1
	}

	if err := ledger.ValidateNoDuplicateJSONKeys(raw); err != nil {
		res := ledger.ProofVerificationResult{
			Verified:       false,
			SelfConsistent: false,
			Anchored:       false,
			Status:         "INVALID",
			Error:          fmt.Sprintf("invalid proof JSON: %v", err),
		}
		_ = json.NewEncoder(os.Stdout).Encode(res)
		return 1
	}

	var bundle ledger.AuditProofBundle
	if err := json.Unmarshal(raw, &bundle); err != nil {
		res := ledger.ProofVerificationResult{
			Verified:       false,
			SelfConsistent: false,
			Anchored:       false,
			Status:         "INVALID",
			Error:          fmt.Sprintf("invalid proof JSON: %v", err),
		}
		_ = json.NewEncoder(os.Stdout).Encode(res)
		return 1
	}

	res, vErr := ledger.VerifyAuditProofAnchored(bundle, ledger.AnchorVerifyOptions{
		ExpectRoot:       *expectRoot,
		ExpectAnchorRoot: *expectAnchorRoot,
		ExpectAnchorSeq:  *expectAnchorSeq,
	})
	_ = json.NewEncoder(os.Stdout).Encode(res)
	if vErr != nil {
		fmt.Fprintf(os.Stderr, "verify-proof failed: %v\n", vErr)
		return 1
	}
	if res.Anchored {
		return 0
	}
	if *allowUnanchored {
		return 0
	}
	fmt.Fprintln(os.Stderr, "verify-proof: bundle is self-consistent but UNANCHORED; supply --expect-root (or --expect-anchor-root covering entry.seq) or --allow-unanchored")
	return 3
}
