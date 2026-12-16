package provider

import (
	"testing"

	ec "github.com/bsv-blockchain/go-sdk/primitives/ec"
	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/pushdrop"

	"github.com/lightwebinc/bstore/storerec"
)

// A host taking an advertisement transaction from the outbox tells
// OnAdvertised of every root it advertises, and of nothing else.
func TestAdvertisedRoots(t *testing.T) {
	priv, pub := ec.PrivateKeyFromBytes(append(make([]byte, 31), 7))
	adKey, err := wallet.NewKeyDeriver(priv).DerivePrivateKey(storerec.AdProtocol, storerec.AdKeyID, pushdrop.Anyone())
	if err != nil {
		t.Fatal(err)
	}
	tx := transaction.NewTransaction()
	roots := [][32]byte{{1}, {2}}
	for _, root := range roots {
		fields, err := storerec.AdvertisementFields(pub.Compressed(), adKey, root,
			"https://a.example"+storerec.CHIRPURLSuffix(root), 1_900_000_000, 100)
		if err != nil {
			t.Fatal(err)
		}
		s := script.Script(storerec.AdvertisementScript(adKey.PubKey(), fields))
		tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: &s})
	}
	change := script.Script{script.OpTRUE}
	tx.AddOutput(&transaction.TransactionOutput{Satoshis: 1, LockingScript: &change})
	beef, err := tx.BEEF()
	if err != nil {
		t.Fatal(err)
	}
	var got [][32]byte
	advertisedRoots(beef, func(r [32]byte) { got = append(got, r) })
	if len(got) != 2 || got[0] != roots[0] || got[1] != roots[1] {
		t.Fatalf("told of %x, want %x", got, roots)
	}
	advertisedRoots([]byte("not a beef"), func([32]byte) { t.Fatal("told of a root in bytes that are no BEEF") })
}
