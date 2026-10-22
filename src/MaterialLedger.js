// ==========================================
// DAILY MAINTENANCE & EMERGENCY TOOLS
// ==========================================
function runDowntimeMaintenance(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const LOG = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('MAINTENANCE') : console;

  LOG.info("Starting Daily Ledger Maintenance...");

  let needsWakeUp = false;
  try {
    if (typeof pauseSheet === 'function') {
      needsWakeUp = pauseSheet(ss);
    }
  } catch (pauseErr) {
    LOG.warn("Failed to set pause utility flags: " + pauseErr.message);
  }

  try {
    if (typeof ML !== 'undefined' && typeof ML.forSheet === 'function') {
      ML.forSheet("Material_Ledger").condenseHistory(30, ['type_id', 'source', 'char'], true);
      LOG.info("Material Ledger Condensed.");

      ML.forSheet("Sales_Ledger").condenseHistory(30, ['type_id', 'source', 'char'], true);
      LOG.info("Sales Ledger Condensed.");
    } else {
      LOG.error("Material Ledger library (ML) is not defined.");
    }
  } catch (e) {
    LOG.error("Maintenance Error during ledger condensation: " + e.message);
  } finally {
    if (needsWakeUp && typeof wakeUpSheet === 'function') {
      try {
        wakeUpSheet(ss);
      } catch (wakeErr) {
        LOG.error("Failed to wake up sheet: " + wakeErr.message);
      }
    }
  }
}

function runMaterialLedgerMaintenance(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const LOG = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('MAINTENANCE') : console;

  LOG.info("Starting Material Ledger Daily Maintenance...");
  let needsWakeUp = false;
  try {
    if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);
    if (typeof ML !== 'undefined' && typeof ML.forSheet === 'function') {
      ML.forSheet("Material_Ledger").condenseHistory(30, ['type_id', 'source', 'char'], true);
      LOG.info("Material Ledger Condensed Successfully.");
    }
  } catch (e) {
    LOG.error("Material Ledger Maintenance Error: " + e.message);
  } finally {
    if (needsWakeUp && typeof wakeUpSheet === 'function') {
      try { wakeUpSheet(ss); } catch (wakeErr) { LOG.error("Failed to wake up sheet: " + wakeErr.message); }
    }
  }
}

function runSalesLedgerMaintenance(ss) {
  ss = (ss && typeof ss.getSheetByName === 'function') ? ss : SpreadsheetApp.getActiveSpreadsheet();
  const LOG = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('MAINTENANCE') : console;

  LOG.info("Starting Sales Ledger Daily Maintenance...");
  let needsWakeUp = false;
  try {
    if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);
    if (typeof ML !== 'undefined' && typeof ML.forSheet === 'function') {
      ML.forSheet("Sales_Ledger").condenseHistory(30, ['type_id', 'source', 'char'], true);
      LOG.info("Sales Ledger Condensed Successfully.");
    }
  } catch (e) {
    LOG.error("Sales Ledger Maintenance Error: " + e.message);
  } finally {
    if (needsWakeUp && typeof wakeUpSheet === 'function') {
      try { wakeUpSheet(ss); } catch (wakeErr) { LOG.error("Failed to wake up sheet: " + wakeErr.message); }
    }
  }
}

function healMaterialLedger(ss) {
  if (!ss) ss = SpreadsheetApp.getActiveSpreadsheet();
  const ledgerAPI = ML.forSheet('Material_Ledger', ss);
  const existingLedger = ledgerAPI.query({ source: "INDUSTRY" }) || [];

  if (!Array.isArray(existingLedger) || existingLedger.length === 0) {
    console.log("No industry ledger records found to heal.");
    return;
  }

  let healedCount = 0;
  const updatedObjects = [];
  let needsWakeUp = false;

  if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

  try {
    for (const record of existingLedger) {
      const qty = Number(record.qty) || 1;
      const unitVal = Number(String(record.unit_value_filled).replace(/,/g, '').replace(' ISK', '')) || 0;

      if (qty > 10 && unitVal > 1000000) {
        const correctedUnitCost = unitVal / qty;
        record.unit_value_filled = correctedUnitCost;

        let meta = {};
        if (record.metadata) {
          if (typeof record.metadata === 'object') {
            meta = record.metadata;
          } else if (typeof record.metadata === 'string') {
            try {
              meta = JSON.parse(record.metadata);
            } catch (e) {
              meta = {};
            }
          }
        }
        meta.healed_at = new Date().getTime();
        record.metadata = meta;

        if (typeof record.date === 'string' && record.date.includes(':')) {
          const cleanDateStr = record.date.split(':')[0];
          const parsedDate = new Date(cleanDateStr);
          record.date = !isNaN(parsedDate.getTime()) ? parsedDate : new Date();
        } else if (!record.date || !(record.date instanceof Date) && isNaN(new Date(record.date).getTime())) {
          record.date = new Date();
        }

        updatedObjects.push(record);
        healedCount++;
      }
    }

    if (updatedObjects.length > 0) {
      // Chunk writes into batches of 50 to prevent Spreadsheet timeout
      const CHUNK_SIZE = 50;
      for (let i = 0; i < updatedObjects.length; i += CHUNK_SIZE) {
        const chunk = updatedObjects.slice(i, i + CHUNK_SIZE);
        ledgerAPI.upsert(['source', 'type_id', 'contract_id'], chunk, true);
        console.log(`[LEDGER HEALED] Processed batch ${Math.floor(i / CHUNK_SIZE) + 1} of ${Math.ceil(updatedObjects.length / CHUNK_SIZE)}...`);
      }
      console.log(`[LEDGER HEALED] Successfully corrected ${healedCount} corrupted industry rows.`);
    } else {
      console.log("[LEDGER HEALED] No corrupted batch-total rows detected.");
    }

  } catch (e) {
    // Assuming LOG is defined in your global scope, otherwise use console.error
    if (typeof LOG !== 'undefined') {
      LOG.error("Maintenance Error: " + e.message);
    } else {
      console.error("Maintenance Error: " + e.message);
    }
  } finally {
    // This guarantees the sheet wakes back up no matter what happens inside the try block
    if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
  }
}

function FIX_LEDGER_DATES() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheets = ["Sales_Ledger", "Material_Ledger"];

  sheets.forEach(sheetName => {
    const sheet = ss.getSheetByName(sheetName);
    if (!sheet) return;

    const data = sheet.getDataRange().getValues();
    const headers = data[0].map(h => String(h).trim().toLowerCase());
    const dateCol = headers.indexOf('date');

    if (dateCol === -1) return;

    let updated = 0;
    for (let i = 1; i < data.length; i++) {
      const val = data[i][dateCol];
      // Find strings that look like dates and force convert them
      if (typeof val === 'string' && val.includes('-') && val.includes(':')) {
        const parsed = new Date(val);
        if (!isNaN(parsed.getTime())) {
          data[i][dateCol] = parsed;
          updated++;
        }
      }
    }

    if (updated > 0) {
      sheet.getDataRange().setValues(data);
      console.log(`[SUCCESS] Fixed ${updated} broken text dates in ${sheetName}.`);
    } else {
      console.log(`[OK] No broken dates found in ${sheetName}.`);
    }
  });
}


function RUN_MATERIAL_AUDIT() { AUDIT_LEDGER_INTEGRITY("Material_Ledger"); }

function AUDIT_LEDGER_INTEGRITY(sheetName) {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sh = ss.getSheetByName(sheetName);

  if (!sh) {
    console.error(`ERROR: Could not find a sheet named '${sheetName}'. Please check that the name matches your tab exactly.`);
    return;
  }

  const data = sh.getDataRange().getValues();
  const headers = data[0];
  const dateIdx = headers.indexOf('date');
  const typeIdx = headers.indexOf('type_id');

  if (dateIdx === -1 || typeIdx === -1) {
    console.error("ERROR: Sheet missing required headers 'date' or 'type_id'.");
    return;
  }

  const registry = new Map();
  const nearDuplicates = [];

  for (let i = 1; i < data.length; i++) {
    const row = data[i];
    const dateVal = row[dateIdx];

    // Safety check for empty or invalid dates
    if (!dateVal) continue;

    const date = new Date(dateVal);
    const tid = row[typeIdx];

    // Create a key that is just YYYY-MM-DD + TID
    const key = `${date.toISOString().split('T')[0]}|${tid}`;

    if (registry.has(key)) {
      nearDuplicates.push({ key, rowId: i + 1 });
    } else {
      registry.set(key, i + 1);
    }
  }

  if (nearDuplicates.length > 0) {
    console.warn(`FOUND ${nearDuplicates.length} POTENTIAL DEDUPE CONFLICTS in ${sheetName}:`);
    // Log first 10 for clarity
    nearDuplicates.slice(0, 10).forEach(d => console.log(`Conflict at Row ${d.rowId} for key: ${d.key}`));
  } else {
    console.log(`Integrity Check PASSED for ${sheetName}. No conflicting date-TID pairs found.`);
  }
}

function purgeMaterialLedger() { purgeLedger("Material_Ledger"); }
function purgeSalesLedger() { purgeLedger("Sales_Ledger"); }

function purgeLedger(sheetName) {
  var LOG = typeof LoggerEx !== 'undefined' ? LoggerEx.withTag('DEDUPE') : console;
  LOG.info(`Starting ${sheetName} Purge...`);
  try {
    var res = ML.forSheet(sheetName).dedupeExisting(['date', 'type_id', 'source', 'char', 'contract_id']);
    LOG.info(`${sheetName}: Purged ${res.removed} duplicates.`);
  } catch (e) {
    LOG.error("Purge Failed: " + e.message);
  }
}

// ==========================================
// GLOBALS & CACHE
// ==========================================

var GLOBALS = { dataCache: new Map(), rangeCache: new Map() };

function getCachedData(ss, rangeName) {
  if (!GLOBALS.dataCache.has(rangeName)) {
    const range = ss.getRangeByName(rangeName);
    if (!range) return null;
    GLOBALS.rangeCache.set(rangeName, range);
    GLOBALS.dataCache.set(rangeName, range.getValues());
  }
  return GLOBALS.dataCache.get(rangeName);
}

// ==========================================
// CORE ML MODULE
// ==========================================

var ML = (function () {
  var HEAD = ['date', 'type_id', 'item_name', 'qty', 'unit_value', 'source', 'contract_id', 'char', 'unit_value_filled', 'metadata'];

  /**
   * Headers Row 1
   * Named Ranges reflect this and Used by the Sheet
   * Upsert has Dedupe and Filters Blank Line inputs
   * Dates save to Sheet are Sheet objects Input Dates can Be Sheet Objects or ESI Strings incase they'ey're not handled correctly on input
   * Blank Rows Contain no Valid Date objects... We Don't try to Create a phony Date from and invalid object
   */

  function getSS_(providedSs) {
    if (providedSs && typeof providedSs.getParent === 'function') return providedSs.getParent();
    return providedSs || SpreadsheetApp.getActiveSpreadsheet();
  }

  function forSheet(sheetName, providedSs) {
    const ss = getSS_(providedSs);
    var sh = ss.getSheetByName(sheetName);
    if (!sh) sh = getOrCreateSheet(ss, sheetName, HEAD);

    const rawHead = sh.getRange(1, 1, 1, sh.getLastColumn()).getValues()[0];
    const HEAD_CURRENT = rawHead.map(h => String(h).trim());

    const HEAD_LOWER = HEAD_CURRENT.map(h => h.toLowerCase());
    const idxDate = HEAD_LOWER.indexOf('date');
    const idxQty = HEAD_LOWER.indexOf('qty');
    const idxUnitValueFilled = HEAD_LOWER.indexOf('unit_value_filled');

    // --- TRANSLATOR: Now strictly enforces yyyy-MM-dd:HHmmss ---
    function normalizeRow_(r) {
      var out = {};
      let d = r.date;
      let dt;

      // --- STRICT DATE PARSING (ESI ISO Strings & Native Dates) ---
      if (d instanceof Date) {
        dt = d;
      } else if (d) {
        dt = new Date(d);
      } else {
        throw new Error(`CRITICAL: Expected a Date or ESI string, but received type '${typeof d}' (Value: ${JSON.stringify(d)}).`);
      }

      // Catch malformed strings that result in an "Invalid Date"
      if (isNaN(dt.getTime())) {
        throw new Error(`CRITICAL: Could not parse ESI timestamp into a valid Date object (Value: ${d}).`);
      }

      out.date = dt;

      // --- STRICT NUMBER PARSING (IDs & Financials) ---
      out.type_id = Number(String(r.type_id || 0).replace(/,/g, '')) || 0;
      out.item_name = r.item_name || '';
      out.qty = Number(String(r.qty || 0).replace(/,/g, '')) || 0;

      var u0 = Number(String(r.unit_value || 0).replace(/,/g, ''));
      var u1 = Number(String(r.unit_value_filled || 0).replace(/,/g, ''));
      out.unit_value = u0 > 0 ? u0 : '';

      // --- STRICT STRING PARSING ---
      out.source = String(r.source || '').trim();
      out.contract_id = String(r.contract_id || '').trim(); // Absolute String Lock
      out.char = String(r.char || '').trim();

      var finalVal = u0 > 0 ? u0 : (u1 > 0 ? u1 : 0);
      out.unit_value_filled = finalVal > 0 ? finalVal : '';
      out.metadata = (typeof r.metadata === 'object') ? JSON.stringify(r.metadata) : (r.metadata || '');

      // Map back using LOWERCASE headers to guarantee immunity from capitalized sheet columns
      return HEAD_LOWER.map(k => (out[k] === undefined ? '' : out[k]));
    }

    // --- STANDALONE KEY NORMALIZER (DRY & KEY-STABLE) ---
    function _normalizeKeySegment(v, colName) {
      if (colName === 'date') {
        let dt = (v instanceof Date) ? v : new Date(v);
        if (!isNaN(dt.getTime())) {
          return dt.toISOString().split('T')[0];
        }
        return String(v).trim();
      }

      if (colName === 'type_id') {
        const cleanV = String(v || 0).replace(/,/g, '');
        return String(Math.round(Number(cleanV) || 0));
      }

      // THE SHIELD: Never let JS run math or lowercase on the Contract ID
      if (colName === 'contract_id') {
        return String(v).trim();
      }

      // For everything else: strings, names, or generic numbers
      let str = String(v || '').trim();
      const cleanStr = str.replace(/,/g, '');

      // Generic numbers
      if (cleanStr !== '' && !isNaN(Number(cleanStr))) {
        return String(Number(cleanStr));
      }

      // Generic strings (lowercased for safe matching on things like 'source' or 'char')
      return str.toLowerCase();
    }

    function upsertBy(keys, rows, holdAnesthesia, skipSummary) {
      if (!rows || !rows.length) return { appended: 0, upserted: 0, totalRows: 0, status: "SUCCESS" };

      // 1. SCOPE LOCK: Define everything immediately so nothing goes missing
      const last = sh.getLastRow();
      const keyIndices = keys.map(k => {
        const idx = HEAD_LOWER.indexOf(k.toLowerCase().trim());
        if (idx === -1) throw new Error(`CRITICAL: Key "${k}" not found.`);
        return idx;
      });

      const incomingRows = [];
      const validQtyIdx = HEAD_LOWER.indexOf('qty');
      const validTypeIdIdx = HEAD_LOWER.indexOf('type_id');
      const validDateIdx = HEAD_LOWER.indexOf('date');

      // 2. NORMALIZE
      rows.forEach(obj => {
        const out = normalizeRow_(obj);
        const checkQty = Number(out[validQtyIdx]) || 0;
        const checkTypeId = Number(out[validTypeIdIdx]) || 0;
        const checkDate = out[validDateIdx];

        if (checkTypeId <= 0 || Math.abs(checkQty) === 0 || !(checkDate instanceof Date) || isNaN(checkDate.getTime())) {
          return;
        }

        const k = keyIndices.map(idx => _normalizeKeySegment(out[idx], HEAD_LOWER[idx])).join('|');
        incomingRows.push({ key: k, data: out });
      });

      if (incomingRows.length === 0) return { appended: 0, upserted: 0, totalRows: 0, status: "SUCCESS" };

      const existingKeys = new Set();
      let fullExistingData = [];

      // 3. LOAD EXISTING
      if (last >= 2) {
        fullExistingData = sh.getRange(2, 1, last - 1, HEAD_CURRENT.length).getValues();
        fullExistingData.forEach(row => {
          const k = keyIndices.map(idx => _normalizeKeySegment(row[idx], HEAD_LOWER[idx])).join('|');
          existingKeys.add(k);
        });
      }

      // 4. SQUASH INCOMING AND SEPARATE UPDATES VS APPENDS (The Twin Trap Fix)
      const squashedIncoming = new Map();
      incomingRows.forEach(item => squashedIncoming.set(item.key, item.data));

      const pureAppends = [];
      const updates = new Map();

      squashedIncoming.forEach((data, key) => {
        if (existingKeys.has(key)) {
          updates.set(key, data);
        } else {
          pureAppends.push(data);
        }
      });

      let needsWakeUp = false;
      let finalRowsCount = last - 1;
      const initialUpdatesCount = updates.size;

      // 5. WRITE
      try {
        if (!holdAnesthesia && typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

        if (initialUpdatesCount === 0 && pureAppends.length > 0) {
          sh.getRange(last + 1, 1, pureAppends.length, HEAD_CURRENT.length).setValues(pureAppends);
          finalRowsCount = (last - 1) + pureAppends.length;
        }
        else if (initialUpdatesCount > 0) {
          const finalData = [];
          fullExistingData.forEach(row => {
            const k = keyIndices.map(idx => _normalizeKeySegment(row[idx], HEAD_LOWER[idx])).join('|');
            if (updates.has(k)) {
              finalData.push(updates.get(k));
              updates.delete(k);
            } else {
              finalData.push(row);
            }
          });

          finalData.push(...pureAppends);
          sh.getRange(2, 1, finalData.length, HEAD_CURRENT.length).setValues(finalData);
          finalRowsCount = finalData.length;
        }

        const rangeName = (sheetName === "Material_Ledger") ? "NR_MATERIAL_LEDGER" : "NR_SALES_LEDGER";
        ss.setNamedRange(rangeName, sh.getRange(1, 1, finalRowsCount + 1, HEAD_CURRENT.length));

        if (typeof GLOBALS !== 'undefined' && GLOBALS.dataCache) GLOBALS.dataCache.delete(rangeName);

        if (pureAppends.length > 0 || initialUpdatesCount > 0) {
          if (!skipSummary) updateBlendedSummary();
        }

        return { appended: pureAppends.length, upserted: initialUpdatesCount, totalRows: finalRowsCount, status: "SUCCESS" };

      } finally {
        if (!holdAnesthesia && needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
      }
    }

    function query(criteria) {
      const rangeName = (sheetName === "Material_Ledger") ? "NR_MATERIAL_LEDGER" : "NR_SALES_LEDGER";
      const data = getCachedData(ss, rangeName);
      if (!data || data.length < 2) return [];
      return data.slice(1).map(row => {
        const obj = {};
        // FIX: Force all properties to lowercase so updateBlendedSummary can safely read them
        HEAD_LOWER.forEach((h, i) => obj[h] = row[i]);
        if (typeof criteria === 'object') {
          for (let key in criteria) {
            const lowerKey = String(key).toLowerCase().trim();
            if (Array.isArray(criteria[key]) && !criteria[key].includes(obj[lowerKey])) return null;
            else if (!Array.isArray(criteria[key]) && obj[lowerKey] != criteria[key]) return null;
          }
        }
        return obj;
      }).filter(item => item !== null);
    }

    function condenseHistory(cutoffDays, keys, holdAnesthesia) {
      const lastRow = sh.getLastRow();
      if (lastRow <= 2) return { rows: 0, status: "SUCCESS" };

      const rangeName = (sheetName === "Material_Ledger") ? "NR_MATERIAL_LEDGER" : "NR_SALES_LEDGER";
      const data = getCachedData(ss, rangeName);
      if (!data || data.length < 2) return { rows: 0, status: "SUCCESS" };

      const rows = data.slice(1);
      const cutoffDate = new Date();
      cutoffDate.setDate(cutoffDate.getDate() - cutoffDays);
      cutoffDate.setHours(0, 0, 0, 0);

      const keptRows = [];
      const condensedGroups = new Map();
      const metadataIdx = HEAD_LOWER.indexOf('metadata');

      // Helper to safely extract JSON metadata
      // Helper to safely extract JSON or malformed metadata
      function parseMeta(metaStr) {
        if (!metaStr || typeof metaStr !== 'string') return {};
        let obj = {};

        // Regex extracts keys and numbers from both {"runs": 10} and {me=10.0} 
        const regex = /([a-zA-Z0-9_]+)["']?\s*[=:]\s*(-?\d+\.?\d*)/g;
        let match;

        while ((match = regex.exec(metaStr)) !== null) {
          obj[match[1]] = Number(match[2]);
        }

        return obj;
      }

      rows.forEach(row => {
        const rawDate = row[idxDate];
        const rowDate = (rawDate instanceof Date) ? rawDate : new Date(rawDate || 0);

        if (rowDate < cutoffDate) {
          const yearMonth = `${rowDate.getFullYear()}-${String(rowDate.getMonth() + 1).padStart(2, '0')}`;

          const baseKey = keys.map(key => {
            const idx = HEAD_LOWER.indexOf(String(key).toLowerCase());
            return _normalizeKeySegment(row[idx], HEAD_LOWER[idx]);
          }).join('|');

          const k = `${yearMonth}|${baseKey}`;

          const idxUnitValue = HEAD_LOWER.indexOf('unit_value');
          const actualPrice = Number(row[idxUnitValue]) || Number(row[idxUnitValueFilled]) || 0;
          const rowQty = Number(row[idxQty]) || 0;

          // Parse row metadata
          const rowMeta = metadataIdx !== -1 ? parseMeta(row[metadataIdx]) : {};

          if (!condensedGroups.has(k)) {
            let newRow = [...row];
            let bucketDate = new Date(rowDate.getFullYear(), rowDate.getMonth(), 1);
            newRow[idxDate] = bucketDate;
            newRow.total_cost = rowQty * actualPrice;

            if (idxUnitValue !== -1) newRow[idxUnitValue] = '';

            // Initialize metadata weighted tracker
            newRow._metaTracker = {};
            for (let mKey in rowMeta) {
              let val = Number(rowMeta[mKey]);
              if (!isNaN(val)) newRow._metaTracker[mKey] = val * rowQty;
            }

            condensedGroups.set(k, newRow);
          } else {
            let group = condensedGroups.get(k);
            const newCost = rowQty * actualPrice;

            // Update metadata weighted tracker
            if (!group._metaTracker) group._metaTracker = {};
            for (let mKey in rowMeta) {
              let val = Number(rowMeta[mKey]);
              if (!isNaN(val)) {
                group._metaTracker[mKey] = (group._metaTracker[mKey] || 0) + (val * rowQty);
              }
            }

            group[idxQty] = Number(group[idxQty]) + rowQty;
            group.total_cost += newCost;

            const totalQty = Number(group[idxQty]);
            group[idxUnitValueFilled] = totalQty > 0 ? (group.total_cost / totalQty) : 0;
            condensedGroups.set(k, group);
          }
        } else {
          keptRows.push(row);
        }
      });

      const condensedRows = Array.from(condensedGroups.values()).map(r => {
        delete r.total_cost;

        // Finalize metadata averages
        const totalQty = Number(r[idxQty]) || 1;
        if (r._metaTracker && metadataIdx !== -1) {
          let finalMeta = {};
          for (let mKey in r._metaTracker) {
            // Calculate average and round to 2 decimal places to avoid floating point bloat
            finalMeta[mKey] = Number((r._metaTracker[mKey] / totalQty).toFixed(2));
          }
          r[metadataIdx] = Object.keys(finalMeta).length > 0 ? JSON.stringify(finalMeta) : '';
        }
        delete r._metaTracker;

        return r;
      });

      const finalRows = keptRows.concat(condensedRows);

      let needsWakeUp = false;
      try {
        if (!holdAnesthesia && typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

        if (lastRow > 1) sh.getRange(2, 1, lastRow - 1, HEAD_CURRENT.length).clearContent();

        if (finalRows.length > 0) {
          sh.getRange(2, 1, finalRows.length, HEAD_CURRENT.length).setValues(finalRows);

          const rowsDiff = (lastRow - 1) - finalRows.length;
          if (rowsDiff > 0) {
            sh.deleteRows(finalRows.length + 2, rowsDiff);
          }

          GLOBALS.dataCache.delete(rangeName);
          updateBlendedSummary();
        }

        return { rows: finalRows.length, status: "SUCCESS" };
      } finally {
        if (!holdAnesthesia && needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
      }
    }


    function dedupeExisting(keys) {
      const keyIndices = keys.map(k => {
        const idx = HEAD_CURRENT.indexOf(k.trim());
        if (idx === -1) throw new Error(`CRITICAL: Key "${k}" not found.`);
        return idx;
      });

      const contractIdx = HEAD_LOWER.indexOf('contract_id');
      const existingMap = new Map();
      const last = sh.getLastRow();

      if (last < 2) return { removed: 0, status: "NO_DATA" };

      const data = sh.getRange(2, 1, last - 1, HEAD_CURRENT.length).getValues();
      const originalCount = data.length;

      data.forEach((row) => {
        let k;
        // THE FIX: If a contract_id exists and is valid, use it as the absolute unique key
        if (contractIdx !== -1 && row[contractIdx] && String(row[contractIdx]).trim() !== '') {
          k = `CID|${String(row[contractIdx]).trim()}`;
        } else {
          // Fallback to standard compound key for non-contract entries
          k = keyIndices.map(idx => _normalizeKeySegment(row[idx], HEAD_LOWER[idx])).join('|');
        }
        existingMap.set(k, row);
      });

      const allValues = Array.from(existingMap.values());
      const newCount = allValues.length;
      const removedCount = originalCount - newCount;

      if (removedCount === 0) {
        return { removed: 0, status: "NO_DUPLICATES" };
      }

      let needsWakeUp = false;
      try {
        if (typeof pauseSheet === 'function') needsWakeUp = pauseSheet(ss);

        if (last > 1) sh.getRange(2, 1, last - 1, HEAD_CURRENT.length).clearContent();
        sh.getRange(2, 1, allValues.length, HEAD_CURRENT.length).setValues(allValues);

        const rowsDiff = (last - 1) - allValues.length;
        if (rowsDiff > 0) {
          sh.deleteRows(allValues.length + 2, rowsDiff);
        }

        const rangeName = (sheetName === "Material_Ledger") ? "NR_MATERIAL_LEDGER" : "NR_SALES_LEDGER";
        ss.setNamedRange(rangeName, sh.getRange(1, 1, allValues.length + 1, HEAD_CURRENT.length));

        if (typeof GLOBALS !== 'undefined' && GLOBALS.dataCache) {
          GLOBALS.dataCache.delete(rangeName);
        }

        updateBlendedSummary();

        return { removed: removedCount, status: "SUCCESS" };
      } finally {
        if (needsWakeUp && typeof wakeUpSheet === 'function') wakeUpSheet(ss);
      }
    }

    function updateBlendedSummary(sheetName = "Material_Ledger") {
      const ss = SpreadsheetApp.getActiveSpreadsheet();
      const isMaterial = (sheetName === "Material_Ledger");
      const targetSheetName = isMaterial ? "Blended_Cost" : "Blended_Sales";
      const targetRangeName = isMaterial ? "NR_BLENDED_COST" : "NR_BLENDED_SALES";

      const summarySheet = ss.getSheetByName(targetSheetName);
      if (!summarySheet) {
        console.error(targetSheetName + ' sheet not found.');
        return;
      }

      // NOTE: Ensure your query() function is globally accessible or replace this with the logic to fetch ledger data
      const ledgerData = query(sheetName);
      if (!ledgerData || ledgerData.length === 0) return;

      const now = new Date();
      now.setHours(0, 0, 0, 0);

      // ADDED: 3-Day Cutoff Definition
      const cutoff3d = new Date(now);
      cutoff3d.setDate(cutoff3d.getDate() - 3);

      const cutoff5d = new Date(now);
      cutoff5d.setDate(cutoff5d.getDate() - 5);

      const cutoff7d = new Date(now);
      cutoff7d.setDate(cutoff7d.getDate() - 7);

      const cutoff30d = new Date(now);
      cutoff30d.setDate(cutoff30d.getDate() - 30);

      const cutoff90d = new Date(now);
      cutoff90d.setDate(cutoff90d.getDate() - 90);

      const summaryMap = new Map();

      ledgerData.forEach(row => {
        const id = Number(row.type_id);
        const qty = Number(row.qty) || 0;
        const price = Number(row.unit_value) || Number(row.unit_value_filled) || 0;
        const rawDate = row.date;
        const rowDate = (rawDate instanceof Date) ? rawDate : new Date(rawDate || 0);

        if (!id || qty === 0) return;

        if (!summaryMap.has(id)) {
          summaryMap.set(id, {
            type_id: id,
            total_qty: 0,
            total_sum: 0,
            // ADDED: 3-Day Base Variables
            qty_3d: 0,
            sum_3d: 0,
            qty_5d: 0,
            sum_5d: 0,
            qty_7d: 0,
            sum_7d: 0,
            qty_30d: 0,
            sum_30d: 0,
            qty_90d: 0,
            sum_90d: 0
          });
        }

        const current = summaryMap.get(id);

        // 1. Lifetime Totals
        current.total_qty += qty;
        current.total_sum += (qty * price); // FIX: Restored multiplier

        // 2. ADDED: 3-Day Window
        if (rowDate >= cutoff3d) {
          current.qty_3d += qty;
          current.sum_3d += (qty * price); // FIX: Restored multiplier
        }

        // 3. 5-Day Window
        if (rowDate >= cutoff5d) {
          current.qty_5d += qty;
          current.sum_5d += (qty * price); // FIX: Restored multiplier
        }

        // 4. 7-Day Window
        if (rowDate >= cutoff7d) {
          current.qty_7d += qty;
          current.sum_7d += (qty * price); // FIX: Restored multiplier
        }

        // 5. 30-Day Window
        if (rowDate >= cutoff30d) {
          current.qty_30d += qty;
          current.sum_30d += (qty * price); // FIX: Restored multiplier
        }

        // 6. 90-Day Window
        if (rowDate >= cutoff90d) {
          current.qty_90d += qty;
          current.sum_90d += (qty * price); // FIX: Restored multiplier
        }
      });

      const columnsToSave = [
        'type_id',
        'total_sum',
        'unit_weighted_average', // Lifetime Weighted Average
        'total_qty',
        'qty_3d',    // ADDED: 3-day header for cost cascade
        'unit_3d',   // ADDED: 3-day header for cost cascade
        'qty_5d',
        'unit_5d',
        'qty_7d',
        'unit_7d',
        'qty_30d',
        'unit_30d',
        'qty_90d',
        'unit_90d'
      ];
      const outputData = [];

      summaryMap.forEach(obj => {
        obj.unit_weighted_average = obj.total_qty !== 0 ? Number((obj.total_sum / obj.total_qty).toFixed(6)) : 0;
        // ADDED: 3-Day Division Logic
        obj.unit_3d = obj.qty_3d !== 0 ? Number((obj.sum_3d / obj.qty_3d).toFixed(6)) : 0;
        obj.unit_5d = obj.qty_5d !== 0 ? Number((obj.sum_5d / obj.qty_5d).toFixed(6)) : 0;
        obj.unit_7d = obj.qty_7d !== 0 ? Number((obj.sum_7d / obj.qty_7d).toFixed(6)) : 0;
        obj.unit_30d = obj.qty_30d !== 0 ? Number((obj.sum_30d / obj.qty_30d).toFixed(6)) : 0;
        obj.unit_90d = obj.qty_90d !== 0 ? Number((obj.sum_90d / obj.qty_90d).toFixed(6)) : 0;

        const rowArray = columnsToSave.map(col => obj[col] !== undefined ? obj[col] : '');
        outputData.push(rowArray);
      });

      if (outputData.length === 0) return;

      // IMPORTANT: Manually write headers to Row 1 so the _getColIndexMap function can find 'unit_3d'
      summarySheet.getRange(1, 1, 1, columnsToSave.length).setValues([columnsToSave]);

      const sumLast = summarySheet.getLastRow();
      if (sumLast > 1) {
        summarySheet.getRange(2, 1, sumLast - 1, columnsToSave.length).clearContent(); // FIX: Restored minus sign
      }

      summarySheet.getRange(2, 1, outputData.length, columnsToSave.length).setValues(outputData);

      const rowsDiff = (sumLast - 1) - outputData.length; // FIX: Restored minus sign
      if (rowsDiff > 0) {
        summarySheet.deleteRows(outputData.length + 2, rowsDiff);
      }

      ss.setNamedRange(targetRangeName, summarySheet.getRange(1, 1, outputData.length + 1, columnsToSave.length));

      if (typeof GLOBALS !== 'undefined' && GLOBALS.dataCache) {
        GLOBALS.dataCache.delete(targetRangeName);
      }
    }

    return {
      upsert: upsertBy,
      query: query,
      condenseHistory: condenseHistory,
      dedupeExisting: dedupeExisting,
      updateBlendedSummary: updateBlendedSummary 
    };
  }

  return { forSheet: forSheet };
})();

function retroactivelyNormalizeLedgers() {
  const ss = SpreadsheetApp.getActiveSpreadsheet();
  const sheetsToFix = ["Material_Ledger", "Sales_Ledger"];

  sheetsToFix.forEach(sheetName => {
    const sh = ss.getSheetByName(sheetName);

    if (!sh) {
      console.error(`CRITICAL: Could not find a sheet named "${sheetName}". Skipping.`);
      return;
    }

    const lastRow = sh.getLastRow();
    const lastCol = sh.getLastColumn();

    if (lastRow < 2) {
      console.warn(`No data found in ${sheetName}.`);
      return;
    }

    console.log(`Starting normalization for ${sheetName}... processing ${lastRow - 1} rows.`);

    const headers = sh.getRange(1, 1, 1, lastCol).getValues()[0].map(h => String(h).toLowerCase().trim());
    const data = sh.getRange(2, 1, lastRow - 1, lastCol).getValues();

    const dateIdx = headers.indexOf('date');

    const numericIndices = headers.reduce((acc, header, idx) => {
      if (['type_id', 'qty', 'unit_value', 'price', 'cost', 'tax', 'vol'].some(kw => header.includes(kw))) {
        acc.push(idx);
      }
      return acc;
    }, []);

    const fixedData = data.map(row => {
      if (dateIdx !== -1 && typeof row[dateIdx] === 'string') {
        const dStr = row[dateIdx].trim();
        const mangledMatch = dStr.match(/^(\d{4}-\d{2}-\d{2}):(\d{2})(\d{2})(\d{2})$/);

        if (mangledMatch) {
          const cleanIso = `${mangledMatch[1]}T${mangledMatch[2]}:${mangledMatch[3]}:${mangledMatch[4]}`;
          const parsedDt = new Date(cleanIso);
          if (!isNaN(parsedDt.getTime())) row[dateIdx] = parsedDt;
        } else {
          const parsedDt = new Date(dStr);
          if (!isNaN(parsedDt.getTime())) row[dateIdx] = parsedDt;
        }
      }

      numericIndices.forEach(idx => {
        let val = row[idx];
        if (val !== "" && val !== null) {
          let cleanNum = Number(String(val).replace(/,/g, '').trim());
          if (!isNaN(cleanNum)) {
            row[idx] = cleanNum;
          }
        }
      });

      return row;
    });

    sh.getRange(2, 1, lastRow - 1, lastCol).setValues(fixedData);
    console.log(`Success! Normalized ${lastRow - 1} rows in ${sheetName}.`);
  });
}