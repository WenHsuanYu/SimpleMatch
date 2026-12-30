package com.simplematch.accountservice.authority;

import java.util.Objects;

/**
 * Immutable account inventory composed from identity, inventory, and revision state.
 *
 * @param identity account and instrument identity
 * @param inventory long/short inventory state
 * @param revision optimistic version and update timestamp
 */
public record AccountPosition(
    AccountPositionIdentity identity,
    AccountPositionInventory inventory,
    AccountPositionRevision revision) {
  /** Requires the three independent semantic parts of an account position. */
  public AccountPosition {
    Objects.requireNonNull(identity, "identity");
    Objects.requireNonNull(inventory, "inventory");
    Objects.requireNonNull(revision, "revision");
  }

  /** Returns an empty position for controlled account administration. */
  public static AccountPosition provisioned(AccountId accountId, String symbol, long now) {
    return provisioned(accountId, symbol, 0, now);
  }

  /** Returns a position initialized with non-negative long inventory for administration. */
  public static AccountPosition provisioned(
      AccountId accountId, String symbol, long longQuantity, long now) {
    return new AccountPosition(
        new AccountPositionIdentity(accountId, symbol),
        new AccountPositionInventory(longQuantity, 0, 0, 0),
        AccountPositionRevision.initial(now));
  }

  /** Returns a copy with a new inventory and optimistic revision. */
  public AccountPosition withInventory(
      AccountPositionInventory nextInventory, AccountPositionRevision nextRevision) {
    return new AccountPosition(identity, nextInventory, nextRevision);
  }

  /** Returns the canonical Account-domain identity. */
  public AccountId accountIdentity() {
    return identity.accountId();
  }

  /** Returns the account identifier for boundary projections. */
  public String accountId() {
    return accountIdentity().wireValue();
  }

  /** Returns the instrument symbol for boundary projections. */
  public String symbol() {
    return identity.symbol();
  }

  /** Returns long inventory. */
  public long longQuantity() {
    return inventory.longQuantity();
  }

  /** Returns short inventory. */
  public long shortQuantity() {
    return inventory.shortQuantity();
  }

  /** Returns reserved long inventory. */
  public long reservedLongQuantity() {
    return inventory.reservedLongQuantity();
  }

  /** Returns reserved short inventory. */
  public long reservedShortQuantity() {
    return inventory.reservedShortQuantity();
  }

  /** Returns the optimistic version. */
  public long version() {
    return revision.version();
  }

  /** Returns the last update timestamp. */
  public long updatedAtUnixMs() {
    return revision.updatedAtUnixMs();
  }
}
