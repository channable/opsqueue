# OpsQueue changelog

## 0.47.0

Add a fallback for consumers to poll for work, even if there were no notifications - @SemMulder

Add missing `notify_on_available` calls, solving a bug where consumers didn't wake up - @SemMulder

Less log spam on DEBUG level - @SemMulder

Bump rust-toolchain from 1.97.1 to 1.100.1, and bump the cargo group

## 0.46.0

Use `Connection::on_commit` for metric reporting and `notify_on_insert` - @SemMulder

## 0.45.2

Bump Python from 3.13 to 3.14, and bump `nixpkgs`

## 0.45.1

`fetch_and_reserve_chunks` sees a single picture/snapshot - @jerbaroo

## 0.45.0

Add `Connection::on_commit` - @SemMulder

## 0.44.0

Allow context in `DatabaseError` - @jerbaroo

## 0.43.0

Expose `ProducerClient.store_chunks` on Python side - @SemMulder

## 0.42.0

Remove `Reserver`'s type parameters - @jerbaroo
