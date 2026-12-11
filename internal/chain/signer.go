package chain

import (
	"context"
	"fmt"
	"io"
	stdmath "math"
	"strconv"
	"sync"

	"cosmossdk.io/math"
	"github.com/cosmos/cosmos-sdk/client"
	"github.com/cosmos/cosmos-sdk/codec"
	codectypes "github.com/cosmos/cosmos-sdk/codec/types"
	cryptocodec "github.com/cosmos/cosmos-sdk/crypto/codec"
	"github.com/cosmos/cosmos-sdk/crypto/keyring"
	sdk "github.com/cosmos/cosmos-sdk/types"
	"github.com/cosmos/cosmos-sdk/types/tx/signing"
	authsigning "github.com/cosmos/cosmos-sdk/x/auth/signing"
	authtx "github.com/cosmos/cosmos-sdk/x/auth/tx"
	authtypes "github.com/cosmos/cosmos-sdk/x/auth/types"
	"github.com/cosmos/cosmos-sdk/x/authz"
	banktypes "github.com/cosmos/cosmos-sdk/x/bank/types"
	"golang.org/x/sync/semaphore"

	billingtypes "github.com/manifest-network/manifest-ledger/x/billing/types"
)

const (
	// gasPriceDivisor converts gas price from micro-units to base units.
	gasPriceDivisor = 1_000_000
	// minFeeAmount is the minimum fee amount in base units.
	minFeeAmount = 1
)

// Signer handles transaction signing using a Cosmos keyring.
type Signer struct {
	transactionOnce sync.Once
	transactionGate *semaphore.Weighted
	keyring         keyring.Keyring
	keyName         string
	address         string
	chainID         string
	txConfig        client.TxConfig
	cdc             codec.Codec
	gasLimit        uint64
	maxGasLimit     uint64         // 0 = no cap; if set, caps the gas limit during out-of-gas retries
	gasAdjustment   math.LegacyDec // multiplier applied to gasLimit at sign time; zero/nil or <=1 disables
	gasPrice        int64
	feeDenom        string
}

// transactionPermit belongs to the signer itself, so primary-only fallback
// and any pool sharing that signer serialize the same account sequence.
func (s *Signer) transactionPermit() *semaphore.Weighted {
	s.transactionOnce.Do(func() { s.transactionGate = semaphore.NewWeighted(1) })
	return s.transactionGate
}

// SignerConfig holds configuration for the transaction signer.
type SignerConfig struct {
	KeyringBackend string
	KeyringDir     string
	KeyName        string
	ChainID        string
	GasLimit       uint64
	MaxGasLimit    uint64  // 0 = no cap; if set, caps the gas limit during out-of-gas retries
	GasAdjustment  float64 // multiplier applied to GasLimit at sign time (Cosmos CLI convention); 0 or 1.0 = no adjustment
	GasPrice       int64
	FeeDenom       string
	Passphrase     string // Keyring passphrase for "file" backend (read from FRED_KEYRING_PASSPHRASE env)
}

// passphraseReader supplies the same passphrase on every Read call.
// The Cosmos SDK file keyring calls input.GetPassword via a bufio.NewReader
// wrapping this reader on each password prompt. On first boot, the password
// is read twice (enter + re-enter). Read must never return io.EOF — doing so
// would cause the second GetPassword to fail and exhaust prompt retries.
type passphraseReader struct {
	data []byte
	pos  int
}

func newPassphraseReader(passphrase string) io.Reader {
	return &passphraseReader{data: []byte(passphrase + "\n")}
}

func (r *passphraseReader) Read(p []byte) (int, error) {
	n := copy(p, r.data[r.pos:])
	r.pos += n
	if r.pos >= len(r.data) {
		r.pos = 0 // reset for the next prompt (first-boot reads twice)
	}
	return n, nil
}

// newCodecAndTxConfig creates the shared codec and tx config used by all signers.
func newCodecAndTxConfig() (codec.Codec, client.TxConfig) {
	interfaceRegistry := codectypes.NewInterfaceRegistry()
	cryptocodec.RegisterInterfaces(interfaceRegistry)
	authtypes.RegisterInterfaces(interfaceRegistry)
	billingtypes.RegisterInterfaces(interfaceRegistry)
	authz.RegisterInterfaces(interfaceRegistry)
	banktypes.RegisterInterfaces(interfaceRegistry)
	cdc := codec.NewProtoCodec(interfaceRegistry)
	txConfig := authtx.NewTxConfig(cdc, authtx.DefaultSignModes)
	return cdc, txConfig
}

// newSignerFromKeyring creates a Signer from a pre-opened keyring.
// The codec and txConfig are shared across all signers in a pool.
func newSignerFromKeyring(kr keyring.Keyring, keyName string, cfg SignerConfig, cdc codec.Codec, txConfig client.TxConfig) (*Signer, error) {
	keyInfo, err := kr.Key(keyName)
	if err != nil {
		return nil, fmt.Errorf("failed to get key %s: %w", keyName, err)
	}

	addr, err := keyInfo.GetAddress()
	if err != nil {
		return nil, fmt.Errorf("failed to get address: %w", err)
	}

	// Convert GasAdjustment (float64) once at construction to math.LegacyDec so
	// the signing hot path uses deterministic big-int/decimal math and needs no
	// float→uint overflow guard. Config validation already bounds the value to
	// [1.0, 3.0] and rejects NaN/Inf, so FormatFloat + Parse cannot fail here.
	var gasAdjustmentDec math.LegacyDec
	if cfg.GasAdjustment > 0 {
		parsed, err := math.LegacyNewDecFromStr(strconv.FormatFloat(cfg.GasAdjustment, 'f', -1, 64))
		if err != nil {
			return nil, fmt.Errorf("parse gas_adjustment %f: %w", cfg.GasAdjustment, err)
		}
		gasAdjustmentDec = parsed
	}

	return &Signer{
		keyring:       kr,
		keyName:       keyName,
		address:       addr.String(),
		chainID:       cfg.ChainID,
		txConfig:      txConfig,
		cdc:           cdc,
		gasLimit:      cfg.GasLimit,
		maxGasLimit:   cfg.MaxGasLimit,
		gasAdjustment: gasAdjustmentDec,
		gasPrice:      cfg.GasPrice,
		feeDenom:      cfg.FeeDenom,
	}, nil
}

// Address returns the signer's address.
func (s *Signer) Address() string {
	return s.address
}

// unpackAccount decodes accountAny into a guaranteed non-nil AccountI.
// Protobuf Any values with an empty type URL unpack to nil without returning
// an error from UnpackAny, so both simulation and signing decode through this
// single boundary.
func (s *Signer) unpackAccount(accountAny *codectypes.Any) (authtypes.AccountI, error) {
	if accountAny == nil {
		return nil, fmt.Errorf("empty account")
	}
	var account authtypes.AccountI
	if err := s.cdc.UnpackAny(accountAny, &account); err != nil {
		return nil, fmt.Errorf("failed to unpack account: %w", err)
	}
	if account == nil {
		return nil, fmt.Errorf("unpacked nil account")
	}
	return account, nil
}

// signTxInternal is the shared implementation for signing transactions.
// If seqOverride is non-nil, its value is used instead of the account's on-chain
// sequence. A pointer is used because sequence 0 is a valid Cosmos SDK value
// (first transaction from a new account).
// If gasLimitOverride is non-nil, its value is used instead of the configured
// gas limit, and the fee is recalculated accordingly.
func (s *Signer) signTxInternal(ctx context.Context, msgs []sdk.Msg, accountAny *codectypes.Any, seqOverride *uint64, gasLimitOverride *uint64) ([]byte, error) {
	account, err := s.unpackAccount(accountAny)
	if err != nil {
		return nil, err
	}

	seq := account.GetSequence()
	if seqOverride != nil {
		seq = *seqOverride
	}

	var gasLimit uint64
	if gasLimitOverride != nil {
		// OOG-retry / pre-seeded path: the value is already adjusted+capped; do
		// not re-apply the multiplier (would double-adjust).
		gasLimit = *gasLimitOverride
	} else {
		var err error
		gasLimit, err = s.adjustAndCapGas(s.gasLimit)
		if err != nil {
			return nil, err
		}
	}

	txBuilder, err := s.buildUnsignedTx(msgs, gasLimit, false /*zeroFee*/)
	if err != nil {
		return nil, err
	}

	keyInfo, err := s.keyring.Key(s.keyName)
	if err != nil {
		return nil, fmt.Errorf("failed to get key: %w", err)
	}

	pubKey, err := keyInfo.GetPubKey()
	if err != nil {
		return nil, fmt.Errorf("failed to get public key: %w", err)
	}

	sigV2 := signing.SignatureV2{
		PubKey: pubKey,
		Data: &signing.SingleSignatureData{
			SignMode:  signing.SignMode_SIGN_MODE_DIRECT,
			Signature: nil,
		},
		Sequence: seq,
	}
	if err := txBuilder.SetSignatures(sigV2); err != nil {
		return nil, fmt.Errorf("failed to set signatures: %w", err)
	}

	signerData := authsigning.SignerData{
		ChainID:       s.chainID,
		AccountNumber: account.GetAccountNumber(),
		Sequence:      seq,
		PubKey:        pubKey,
		Address:       s.address,
	}

	sigV2, err = SignWithPrivKey(
		ctx,
		signing.SignMode_SIGN_MODE_DIRECT,
		signerData,
		txBuilder,
		s.keyring,
		s.keyName,
		s.txConfig,
		seq,
	)
	if err != nil {
		return nil, fmt.Errorf("failed to sign: %w", err)
	}

	if err := txBuilder.SetSignatures(sigV2); err != nil {
		return nil, fmt.Errorf("failed to set final signature: %w", err)
	}

	txBytes, err := s.txConfig.TxEncoder()(txBuilder.GetTx())
	if err != nil {
		return nil, fmt.Errorf("failed to encode transaction: %w", err)
	}

	return txBytes, nil
}

// buildUnsignedTx creates a TxBuilder with msgs, the given (already-derived)
// gasLimit, and the fee. When zeroFee is true the fee is omitted entirely
// (no SetFeeAmount, no minFeeAmount floor) — required for Simulate, whose ante
// skips fee deduction only when the fee is zero. gasLimit must already be
// adjusted/capped; this helper does NOT derive gas.
func (s *Signer) buildUnsignedTx(msgs []sdk.Msg, gasLimit uint64, zeroFee bool) (client.TxBuilder, error) {
	txBuilder := s.txConfig.NewTxBuilder()
	if err := txBuilder.SetMsgs(msgs...); err != nil {
		return nil, fmt.Errorf("failed to set messages: %w", err)
	}
	if gasLimit > uint64(stdmath.MaxInt64) {
		return nil, fmt.Errorf("gas limit %d overflows int64", gasLimit)
	}
	txBuilder.SetGasLimit(gasLimit)
	if !zeroFee {
		// Use math.Int to avoid int64 overflow for large gasLimit * gasPrice products.
		// Ceiling division: the chain validates fee against ceil(gasLimit * gasPrice / 1e6);
		// integer floor would under-pay by one base unit of fee_denom whenever the product
		// isn't an exact multiple of gasPriceDivisor.
		divisor := math.NewInt(gasPriceDivisor)
		feeInt := math.NewInt(int64(gasLimit)).Mul(math.NewInt(s.gasPrice)).Add(divisor).Sub(math.OneInt()).Quo(divisor)
		if feeInt.LT(math.NewInt(minFeeAmount)) {
			feeInt = math.NewInt(minFeeAmount)
		}
		txBuilder.SetFeeAmount(sdk.NewCoins(sdk.NewCoin(s.feeDenom, feeInt)))
	}
	return txBuilder, nil
}

// adjustGas applies the configured gas_adjustment multiplier to raw gas.
// It does NOT apply the maxGasLimit cap. Returns an error only on uint64
// overflow of the multiplication (deterministic big-int math).
func (s *Signer) adjustGas(raw uint64) (uint64, error) {
	if s.gasAdjustment.IsNil() || !s.gasAdjustment.GT(math.LegacyOneDec()) {
		return raw, nil
	}
	adjustedInt := s.gasAdjustment.MulInt(math.NewIntFromUint64(raw)).TruncateInt()
	if !adjustedInt.IsUint64() {
		return 0, fmt.Errorf("gas adjustment overflow: gas=%d * %s = %s exceeds uint64", raw, s.gasAdjustment, adjustedInt)
	}
	return adjustedInt.Uint64(), nil
}

// adjustAndCapGas applies gas_adjustment then clamps to maxGasLimit (if set).
// It applies the maxGasLimit cap on all paths (including when the adjustment
// is a no-op). This is safe because config validation enforces
// max_gas_limit >= gas_limit, so capping a no-op adjustment never truncates
// a value that was already within range.
func (s *Signer) adjustAndCapGas(raw uint64) (uint64, error) {
	adjusted, err := s.adjustGas(raw)
	if err != nil {
		return 0, err
	}
	if s.maxGasLimit > 0 && adjusted > s.maxGasLimit {
		adjusted = s.maxGasLimit
	}
	return adjusted, nil
}

// FallbackGas returns the Simulate-failure fallback gas: the configured
// gas_limit run through the same adjustment+cap as the success path. This is
// the single source of truth for the degraded path (byte-for-byte the legacy
// effective default), used by the broadcast pre-seed when Simulate is down.
func (s *Signer) FallbackGas() (uint64, error) {
	return s.adjustAndCapGas(s.gasLimit)
}

// simDeclaredGas is the gas declared on the sim tx. It is a small fixed value
// (mirrors the SDK's flags.DefaultGasLimit). It must NEVER be gasLimit or
// maxGasLimit: those are operator-tunable (morpheus runs gasLimit=4M) and at/
// above block MaxGas every simulation ante-rejects — manifestd runs
// LimitSimulationGasDecorator under simulate (meter = block MaxGas) and
// SetUpContextDecorator rejects declared > block MaxGas even under simulate. The
// measured GasUsed is unaffected (the meter is block-bounded regardless).
const simDeclaredGas = 200000

// BuildSimTx builds an encoded, zero-fee, dummy-signed tx suitable for the
// Simulate RPC. The signature is empty (Simulate skips sig verification) but
// uses the real pubkey + the account's on-chain sequence (Simulate DOES check
// the sequence). Callers pass simDeclaredGas as declaredGas (see the const).
//
// We deliberately do NOT reuse the SDK's clienttx.CalculateGas /
// Factory.BuildSimTx: they require a tx.Factory + client.Context that fred's
// custom Signer/keyring never constructs, and CalculateGas applies the
// adjustment via uint64(adj*float64(GasUsed)) — the float→uint64 truncation
// fred deliberately replaced with deterministic cosmossdk.io/math (see adjustGas).
func (s *Signer) BuildSimTx(msgs []sdk.Msg, accountAny *codectypes.Any, declaredGas uint64) ([]byte, error) {
	account, err := s.unpackAccount(accountAny)
	if err != nil {
		return nil, err
	}
	txBuilder, err := s.buildUnsignedTx(msgs, declaredGas, true /*zeroFee*/)
	if err != nil {
		return nil, err
	}
	keyInfo, err := s.keyring.Key(s.keyName)
	if err != nil {
		return nil, fmt.Errorf("failed to get key: %w", err)
	}
	pubKey, err := keyInfo.GetPubKey()
	if err != nil {
		return nil, fmt.Errorf("failed to get public key: %w", err)
	}
	sig := signing.SignatureV2{
		PubKey: pubKey,
		Data: &signing.SingleSignatureData{
			SignMode:  signing.SignMode_SIGN_MODE_DIRECT,
			Signature: nil,
		},
		Sequence: account.GetSequence(),
	}
	if err := txBuilder.SetSignatures(sig); err != nil {
		return nil, fmt.Errorf("failed to set sim signature: %w", err)
	}
	return s.txConfig.TxEncoder()(txBuilder.GetTx())
}

// SignWithPrivKey signs using the keyring.
func SignWithPrivKey(
	ctx context.Context,
	signMode signing.SignMode,
	signerData authsigning.SignerData,
	txBuilder client.TxBuilder,
	kr keyring.Keyring,
	keyName string,
	txConfig client.TxConfig,
	sequence uint64,
) (signing.SignatureV2, error) {
	var sigV2 signing.SignatureV2

	// Generate the bytes to be signed
	signBytes, err := authsigning.GetSignBytesAdapter(
		ctx,
		txConfig.SignModeHandler(),
		signMode,
		signerData,
		txBuilder.GetTx(),
	)
	if err != nil {
		return sigV2, err
	}

	// Sign
	sig, _, err := kr.Sign(keyName, signBytes, signMode)
	if err != nil {
		return sigV2, err
	}

	keyInfo, err := kr.Key(keyName)
	if err != nil {
		return sigV2, err
	}

	pubKey, err := keyInfo.GetPubKey()
	if err != nil {
		return sigV2, err
	}

	sigV2 = signing.SignatureV2{
		PubKey: pubKey,
		Data: &signing.SingleSignatureData{
			SignMode:  signMode,
			Signature: sig,
		},
		Sequence: sequence,
	}

	return sigV2, nil
}
