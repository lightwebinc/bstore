package publish

import (
	"context"
	"fmt"

	"github.com/bsv-blockchain/go-sdk/script"
	"github.com/bsv-blockchain/go-sdk/transaction"
	"github.com/bsv-blockchain/go-sdk/wallet"

	"github.com/lightwebinc/bcommon/bwallet"
	"github.com/lightwebinc/bcommon/funding"
	"github.com/lightwebinc/bcommon/mint"
	"github.com/lightwebinc/bcommon/producer"
	"github.com/lightwebinc/bcommon/purse"
)

// payWallet is the wallet a BRC-104 call pays a 402 through (BRC-105):
// it pays from the identity's pool, and after the call keeps the payment
// the payee accepted (Settle) or gives every coin back (Refund).
type payWallet interface {
	wallet.Interface
	Settle() *transaction.Transaction
	Refund()
}

var (
	_ payWallet = (*purse.Purse)(nil)
	_ payWallet = (*poolPurse)(nil)
)

// poolPurse is bcommon purse's client leg for a key held by a wallet
// outside the home: the payment is paid from the home's pool, as the
// embedded purse pays it, and its inputs are signed by that wallet. Every
// other call (the identity key, the BRC-103 signatures) goes to the wallet.
//
// Why not purse.Purse: it holds the embedded wallet itself; and why not
// purse.External: that pays from the wallet's own coins, which would leave
// the home's payment records (notePayment, ReconcilePayments) naming coins
// the pool never held.
type poolPurse struct {
	*bwallet.Signer
	newPayer func() *producer.Payer
	fees     mint.Fees
	maxPay   uint64
	made     []poolPayment
}

type poolPayment struct {
	payer *producer.Payer
	tx    *transaction.Transaction
}

// CreateAction pays exactly one P2PKH output of at most maxPay from the
// pool, with change back to the fund key, and returns it as Atomic BEEF,
// unbroadcast: purse.Purse.CreateAction's rules.
func (p *poolPurse) CreateAction(ctx context.Context, args wallet.CreateActionArgs, _ string) (*wallet.CreateActionResult, error) {
	if len(args.Inputs) != 0 || len(args.Outputs) != 1 || len(args.InputBEEF) != 0 {
		return nil, fmt.Errorf("%w: only one payment output, funded by this wallet", purse.ErrRefusedAction)
	}
	o := args.Outputs[0]
	switch {
	case o.Satoshis == 0:
		return nil, fmt.Errorf("%w: a payment of nothing", purse.ErrRefusedAction)
	case o.Satoshis > p.maxPay:
		return nil, fmt.Errorf("%w: %d satoshis asked, at most %d allowed", purse.ErrOverMaxPay, o.Satoshis, p.maxPay)
	case len(o.LockingScript) == 0:
		return nil, fmt.Errorf("%w: no locking script", purse.ErrRefusedAction)
	}
	dest := script.Script(o.LockingScript)
	if !dest.IsP2PKH() {
		return nil, fmt.Errorf("%w: the payment output is not P2PKH", purse.ErrRefusedAction)
	}
	payer := p.newPayer()
	fee, err := payer.TakeAtLeast(ctx, o.Satoshis+p.fees.Floor)
	if err != nil {
		return nil, err
	}
	change, err := p.FundScript()
	if err != nil {
		payer.GiveBack()
		return nil, err
	}
	tx, err := mint.Payment(ctx, &dest, o.Satoshis, fee, change, p.fees)
	if err != nil {
		payer.GiveBack()
		return nil, err
	}
	beef, err := funding.BEEF(tx)
	if err != nil {
		payer.GiveBack()
		return nil, err
	}
	p.made = append(p.made, poolPayment{payer, tx})
	return &wallet.CreateActionResult{Txid: *tx.TxID(), Tx: beef}, nil
}

// Settle keeps the last payment made, which the payee accepted, and gives
// back the fee coin of every earlier one (purse.Purse.Settle).
func (p *poolPurse) Settle() *transaction.Transaction {
	if len(p.made) == 0 {
		return nil
	}
	last := p.made[len(p.made)-1]
	for _, m := range p.made[:len(p.made)-1] {
		m.payer.GiveBack()
	}
	p.made = nil
	last.payer.Change(last.tx, 0, nil)
	return last.tx
}

// Refund gives back the fee coin of every payment made.
func (p *poolPurse) Refund() {
	for _, m := range p.made {
		m.payer.GiveBack()
	}
	p.made = nil
}
