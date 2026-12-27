import os
import asyncio
import logging
from typing import List, Tuple, Any, Optional

logger = logging.getLogger(__name__)

def group_bulk_sync_chunks(
    pending_updates: List[Tuple[int, List[Any]]],
    max_chunk_rows: int = 1000,
    max_chunk_bytes: int = 8 * 1024 * 1024
) -> List[List[Tuple[int, List[Any]]]]:
    """
    Groups (row_number, write_slice) tuples into contiguous blocks
    limited by max_chunk_rows and max_chunk_bytes.
    Guarantees maximum throughput without exceeding Google Sheets API payload limits.
    """
    if not pending_updates:
        return []
    
    pending_updates.sort(key=lambda x: x[0])
    chunks = []
    current_chunk = []
    current_bytes = 0
    
    for row_num, write_slice in pending_updates:
        row_bytes = sum(len(str(val)) for val in write_slice)
        
        if not current_chunk:
            current_chunk = [(row_num, write_slice)]
            current_bytes = row_bytes
            continue
            
        prev_row = current_chunk[-1][0]
        is_contiguous = (row_num == prev_row + 1)
        exceeds_count = (len(current_chunk) >= max_chunk_rows)
        exceeds_bytes = (current_bytes + row_bytes > max_chunk_bytes)
        
        if is_contiguous and not exceeds_count and not exceeds_bytes:
            current_chunk.append((row_num, write_slice))
            current_bytes += row_bytes
        else:
            chunks.append(current_chunk)
            current_chunk = [(row_num, write_slice)]
            current_bytes = row_bytes
            
    if current_chunk:
        chunks.append(current_chunk)
        
    return chunks

def _group_chunks_into_batches(
    chunks: List[List[Tuple[int, List[Any]]]],
    max_ranges_per_batch: int = 500,
    max_batch_bytes: int = 8 * 1024 * 1024,
) -> List[List[List[Tuple[int, List[Any]]]]]:
    """Packs contiguous row chunks into values.batchUpdate groups bounded by range count and payload bytes."""
    if not chunks:
        return []
    batches: List[List[List[Tuple[int, List[Any]]]]] = []
    cur_batch: List[List[Tuple[int, List[Any]]]] = []
    cur_bytes = 0
    for chunk in chunks:
        c_bytes = sum(len(str(val)) for _, ws in chunk for val in ws)
        if cur_batch and (
            len(cur_batch) >= max_ranges_per_batch
            or cur_bytes + c_bytes > max_batch_bytes
        ):
            batches.append(cur_batch)
            cur_batch = [chunk]
            cur_bytes = c_bytes
        else:
            cur_batch.append(chunk)
            cur_bytes += c_bytes
    if cur_batch:
        batches.append(cur_batch)
    return batches


async def bulk_sync_cache_to_sheet(
    client,
    sheet_id: str,
    sheet_name: str,
    pf_data: list,
    local_cache: Any,
    write_sheet_fn: Any,
    start_row_num: int = 3,
    max_chunk_rows: int = 1000,
    max_chunk_bytes: int = 8 * 1024 * 1024,
    batch_write_ranges_fn: Any = None,
    max_ranges_per_batch: int = 500,
) -> int:
    """
    Scans pf_data against local_cache at startup/resume.
    Identifies all domains completed in local cache that have missing or partial data in the Google Sheet.
    When batch_write_ranges_fn is provided, packs up to max_ranges_per_batch non-contiguous chunks
    (bounded by max_chunk_bytes) into a single values.batchUpdate API call, falling back to per-chunk
    writes only if a batch raises an exception.
    Updates pf_data in memory with the completed 62-column row so downstream checks see it immediately.
    Returns total rows synced.
    """
    if not pf_data or not local_cache:
        return 0

    from fwd_engine.core.schema_constants import convert_legacy_row_to_62col

    pending_updates = []
    # Map row_num -> (pf_idx, full_62) so pf_data is ONLY mutated AFTER sheet write succeeds
    pending_row_meta = {}

    for idx, r in enumerate(pf_data):
        if not r or not r[0]:
            continue
        domain = str(r[0]).strip()
        if not domain:
            continue
        rec = local_cache.get(domain)
        if not rec:
            continue

        # Check if local cache has meaningful results across scraping, LLM, Tracxn writes, CDP, or terminal statuses
        has_summary = bool(rec.get("output_data_summery") or rec.get("sr_sd") or rec.get("sr_ld"))
        has_if = bool(rec.get("output_data_if"))
        has_feed = bool(rec.get("output_data_feed") or rec.get("final_feed_name") or rec.get("feed_verification"))
        has_movement = bool(rec.get("cf_if_status") or rec.get("if_pf_status") or rec.get("cf_if_time"))
        has_cdp_or_outcome = any(
            bool(rec.get(k))
            for k in (
                "cdp_company_name", "cdp_fy", "cdp_logo", "cdp_address",
                "cdp_linkedin", "cdp_social", "cdp_email", "cdp_phone",
                "cdp_published_status", "curation_type", "manual_team",
                "curation_sheet_status", "cdp_sheet_status",
            )
        )
        cache_crawl_st = str(rec.get("engineClearedStatus") or "").strip().upper()
        cache_tc_st = str(rec.get("tc_status") or "").strip().upper()
        has_crawl_progress = (
            cache_crawl_st in ("DONE", "TO BE CHECKED", "NOT WORKING", "PARKED", "REDIRECTION")
            or cache_tc_st.startswith("SUCCESS")
            or cache_tc_st == "FAILED"
        )

        if not (has_summary or has_if or has_feed or has_movement or has_cdp_or_outcome or has_crawl_progress):
            continue

        current_62 = convert_legacy_row_to_62col(r)
        hydrated, _ = local_cache.hydrate_row_from_cache(domain, r)
        full_62 = local_cache.build_57col_write_row(domain, hydrated)

        # Diff the full 45-column R..BJ (indices 17..61) slice: sync whenever cache adds or advances any column
        sheet_needs_sync = any(
            str(full_62[c] or "").strip() != ""
            and str(full_62[c] or "").strip() != str(current_62[c] or "").strip()
            for c in range(17, min(len(full_62), len(current_62)))
        )

        if sheet_needs_sync:
            row_num = start_row_num + idx
            write_slice = full_62[17:]  # Cols R..BJ (45 columns)
            pending_updates.append((row_num, write_slice))
            pending_row_meta[row_num] = (idx, full_62)

    def _commit_pf_rows(chunk_list):
        for r_num, _ in chunk_list:
            meta = pending_row_meta.get(r_num)
            if meta is not None:
                p_idx, p_full = meta
                pf_data[p_idx] = p_full

    if not pending_updates:
        logger.info("✨ [Bulk Cache Sync] All cached domains are already fully in sync with Google Sheet. 0 rows needed flush.")
        return 0

    chunks = group_bulk_sync_chunks(pending_updates, max_chunk_rows=max_chunk_rows, max_chunk_bytes=max_chunk_bytes)
    synced_count = 0

    if batch_write_ranges_fn is not None:
        batches = _group_chunks_into_batches(
            chunks,
            max_ranges_per_batch=max_ranges_per_batch,
            max_batch_bytes=max_chunk_bytes,
        )
        logger.info(
            f"🚀 [Bulk Cache Sync] Found {len(pending_updates)} cached domains needing sheet writeback! "
            f"Flushing {len(chunks)} contiguous chunks in {len(batches)} values.batchUpdate calls "
            f"(up to {max_ranges_per_batch} ranges/call)..."
        )
        for bi, batch in enumerate(batches, 1):
            batch_ranges = [
                (ch[0][0], 18, [x[1] for x in ch])
                for ch in batch
            ]
            batch_row_count = sum(len(ch) for ch in batch)
            try:
                res = await batch_write_ranges_fn(
                    client,
                    sheet_id,
                    sheet_name,
                    batch_ranges,
                    max_ranges_per_call=max_ranges_per_batch,
                )
                if res is False:
                    logger.warning(
                        f"⚠️ [Bulk Cache Sync] Batch {bi}/{len(batches)} skipped (circuit breaker). Stopping remaining flushes."
                    )
                    break
                for ch in batch:
                    _commit_pf_rows(ch)
                synced_count += batch_row_count
                logger.info(
                    f"✨ [Bulk Cache Sync] Flushed batch {bi}/{len(batches)} "
                    f"({len(batch_ranges)} ranges, {batch_row_count} rows: R{batch[0][0][0]}:BJ{batch[-1][-1][0]}) in 1 API call!"
                )
                if bi < len(batches):
                    await asyncio.sleep(0.5)
            except Exception as ex:
                logger.warning(
                    f"Batch sync {bi}/{len(batches)} failed ({ex}). Falling back to per-chunk writes for {len(batch)} chunks..."
                )
                for ci, chunk in enumerate(batch, 1):
                    start_r = chunk[0][0]
                    end_r = chunk[-1][0]
                    chunk_rows = [x[1] for x in chunk]
                    try:
                        w_res = await write_sheet_fn(client, sheet_id, sheet_name, chunk_rows, start_r, start_col=18)
                        if w_res is False:
                            logger.warning(f"⚠️ [Bulk Cache Sync] Fallback chunk {ci} skipped (circuit breaker).")
                            continue
                        _commit_pf_rows(chunk)
                        synced_count += len(chunk_rows)
                        logger.info(f"✨ [Bulk Cache Sync] Fallback flushed chunk {ci}/{len(batch)} ({len(chunk_rows)} rows: R{start_r}:BJ{end_r}) in 1 API call!")
                        await asyncio.sleep(0.5)
                    except Exception as ch_ex:
                        logger.error(f"Error flushing bulk cache fallback chunk {ci} (rows {start_r}-{end_r}): {ch_ex}")
    else:
        logger.info(
            f"🚀 [Bulk Cache Sync] Found {len(pending_updates)} cached domains needing sheet writeback! "
            f"Flushing in {len(chunks)} bulk chunks (up to {max_chunk_rows} rows each) to Google Sheet..."
        )
        for ci, chunk in enumerate(chunks, 1):
            start_r = chunk[0][0]
            end_r = chunk[-1][0]
            chunk_rows = [x[1] for x in chunk]
            try:
                w_res = await write_sheet_fn(client, sheet_id, sheet_name, chunk_rows, start_r, start_col=18)
                if w_res is False:
                    logger.warning(f"⚠️ [Bulk Cache Sync] Chunk {ci}/{len(chunks)} skipped (circuit breaker). Stopping remaining flushes.")
                    break
                _commit_pf_rows(chunk)
                synced_count += len(chunk_rows)
                logger.info(f"✨ [Bulk Cache Sync] Flushed chunk {ci}/{len(chunks)} ({len(chunk_rows)} rows: R{start_r}:BJ{end_r}) in 1 API call!")
                await asyncio.sleep(0.5)
            except Exception as ex:
                logger.error(f"Error flushing bulk cache chunk {ci} (rows {start_r}-{end_r}): {ex}")

    logger.info(f"✅ [Bulk Cache Sync] Successfully synced {synced_count}/{len(pending_updates)} cached rows to Google Sheet!")
    return synced_count
