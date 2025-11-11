<?php
// app.php - fixed single-file PHP port of your Streamlit logic.
// Run: php -S 127.0.0.1:8000 app.php

error_reporting(E_ALL);
ini_set('display_errors', '1');
date_default_timezone_set('UTC');

define('CACHE_FILE', __DIR__ . '/cached_metal_prices.json');
define('DEFAULT_PRICE_GRID', __DIR__ . '/prices.csv'); // diamond grid default
$METAL_API_KEY = getenv('METAL_API_KEY') ?: '';

// -------------------------
// UTILITIES (must come first)
// -------------------------
function safe_json_load($s) {
    if ($s === null) return [];
    $s = trim((string)$s);
    if ($s === '') return [];
    $j = json_decode($s, true);
    if (json_last_error() === JSON_ERROR_NONE && is_array($j)) return $j;
    $s2 = str_replace('""', '"', $s);
    $j = json_decode($s2, true);
    if (json_last_error() === JSON_ERROR_NONE && is_array($j)) return $j;
    return [];
}

function try_parse_details_json($raw) {
    if ($raw === null) return [];
    if (is_array($raw)) return $raw;
    $text = trim((string)$raw);
    if ($text === '') return [];
    $parsed = safe_json_load($text);
    if (is_array($parsed)) return $parsed;
    // try to replace double double-quotes from CSV escapes
    try {
        $fixed = str_replace('""', '"', $text);
        $j = json_decode($fixed, true);
        if (json_last_error() === JSON_ERROR_NONE && is_array($j)) return $j;
    } catch (Exception $e) {}
    return [];
}

function parse_fraction_or_float($v) {
    if ($v === null) return null;
    $s = trim((string)$v);
    if ($s === '') return null;
    if (preg_match('/([0-9]+(?:\.[0-9]+)?)/', $s, $m)) return floatval($m[1]);
    if (strpos($s, '/') !== false) {
        $parts = explode('/', $s);
        if (count($parts) === 2 && is_numeric($parts[0]) && is_numeric($parts[1]) && floatval($parts[1]) != 0.0) {
            return floatval($parts[0]) / floatval($parts[1]);
        }
    }
    if (is_numeric($s)) return floatval($s);
    return null;
}

function detect_clarity_from_text($s) {
    if (!$s) return null;
    $s_up = strtoupper($s);
    $clarities = ["FL","IF","VVS1","VVS2","VS1","VS2","SI1","SI2","I1","I2","I3"];
    foreach ($clarities as $c) {
        if (preg_match('/\b' . preg_quote($c, '/') . '\b/', $s_up)) return $c;
    }
    return null;
}

function detect_color_from_text($s) {
    if (!$s) return null;
    $s_up = strtoupper($s);
    if (preg_match('/(?:COLOR|COL|COLOR:|COL:)\s*([D-Z])\b/', $s_up, $m)) return $m[1];
    if (strpos($s_up, 'COLOR') !== false || strpos($s_up, 'GRADE') !== false) {
        if (preg_match('/\b([D-Z])\b/', $s_up, $m2)) return $m2[1];
    }
    return null;
}

function detect_shape_from_text($s) {
    if (!$s) return null;
    $s_low = strtolower($s);
    if (strpos($s_low, 'round') !== false || strpos($s_low, 'brilliant') !== false) return 'BR';
    foreach (['princess','pear','oval','emerald','cushion'] as $shp) {
        if (strpos($s_low, $shp) !== false) return strtoupper($shp);
    }
    return null;
}

function detect_stone_type_from_text($s) {
    if (!$s) return null;
    $s_low = strtolower($s);
    foreach (['diamond','ruby','sapphire','emerald','opal'] as $stone) {
        if (strpos($s_low, $stone) !== false) return ucfirst($stone);
    }
    return null;
}

// -------------------------
// METAL PRICE FETCHER + CACHE MIGRATOR
// -------------------------
function get_metal_prices_per_gram_usd($apiKey) {
    // canonical: { "Gold": {"24K":..}, "Platinum": .., "Silver": .. }
    $cached = null;
    if (file_exists(CACHE_FILE)) {
        $txt = @file_get_contents(CACHE_FILE);
        if ($txt !== false) $cached = json_decode($txt, true);
    }

    $week = date('o-W');

    // return valid canonical cache
    if (is_array($cached) && isset($cached['date']) && $cached['date'] === $week && isset($cached['prices'])) {
        $p = $cached['prices'];
        if (is_array($p) && isset($p['Gold']) && isset($p['Platinum']) && isset($p['Silver'])) return $p;
    }

    // try legacy upgrade
    $upgrade_candidate = null;
    if (is_array($cached) && isset($cached['prices']) && is_array($cached['prices'])) {
        $legacy = $cached['prices'];
        foreach ($legacy as $k=>$v) {
            if (preg_match('/\d{1,2}/', (string)$k)) {
                $gold_prices = [];
                foreach ($legacy as $lk=>$lv) {
                    if (preg_match('/\d{1,2}/', (string)$lk, $mm)) $gold_prices[intval($mm[0]).'K'] = floatval($lv);
                }
                $upgrade_candidate = ['Gold'=>$gold_prices,'Platinum'=>null,'Silver'=>null];
                break;
            }
        }
    }

    // live fetch
    $gold_live = null;
    $platinum_per_g = null;
    $silver_per_g = null;
    if ($apiKey) {
        try {
            $url = "https://api.metalpriceapi.com/v1/latest?api_key=" . urlencode($apiKey) . "&base=USD&currencies=XPT,XAU,XAG";
            $ch = curl_init($url);
            curl_setopt($ch, CURLOPT_RETURNTRANSFER, true);
            curl_setopt($ch, CURLOPT_TIMEOUT, 10);
            $resp = curl_exec($ch);
            $code = curl_getinfo($ch, CURLINFO_HTTP_CODE);
            curl_close($ch);
            if ($resp !== false && $code >= 200 && $code < 300) {
                $json = json_decode($resp, true);
                $rates = isset($json['rates']) && is_array($json['rates']) ? $json['rates'] : [];
                $usd_per = function($symbol) use ($rates) {
                    $usdkey = 'USD' . $symbol;
                    if (isset($rates[$usdkey]) && $rates[$usdkey]) return floatval($rates[$usdkey]);
                    if (isset($rates[$symbol]) && $rates[$symbol]) {
                        $v = floatval($rates[$symbol]);
                        if ($v != 0.0) return 1.0 / $v;
                    }
                    return null;
                };
                $usd_xau = $usd_per('XAU');
                $usd_xpt = $usd_per('XPT');
                $usd_xag = $usd_per('XAG');
                $per_g = function($usd_per_troy) { return $usd_per_troy === null ? null : ($usd_per_troy / 31.1035); };
                $gold_per_g_24k = $per_g($usd_xau);
                $platinum_per_g = $per_g($usd_xpt);
                $silver_per_g = $per_g($usd_xag);
                if ($gold_per_g_24k !== null) {
                    $karats = [24,22,18,14,10];
                    $gp = [];
                    foreach ($karats as $k) $gp[$k.'K'] = round($gold_per_g_24k * ($k/24), 2);
                    $gold_live = $gp;
                }
            }
        } catch (Exception $e) {
            // ignore and fallback
        }
    }

    // final composition
    if ($gold_live) {
        $final_gold = $gold_live;
    } elseif ($upgrade_candidate && isset($upgrade_candidate['Gold']) && count($upgrade_candidate['Gold'])>0) {
        $final_gold = $upgrade_candidate['Gold'];
    } elseif (is_array($cached) && isset($cached['prices']['Gold']) && is_array($cached['prices']['Gold'])) {
        $final_gold = $cached['prices']['Gold'];
    } else {
        $final_gold = ['24K'=>70.0,'22K'=>64.2,'18K'=>52.5,'14K'=>40.8,'10K'=>29.2];
    }

    if ($platinum_per_g !== null) {
        $final_platinum = round(floatval($platinum_per_g), 4);
    } elseif (is_array($cached) && isset($cached['prices']['Platinum'])) {
        $final_platinum = $cached['prices']['Platinum'];
    } else {
        $final_platinum = 30.0;
    }

    if ($silver_per_g !== null) {
        $final_silver = round(floatval($silver_per_g), 4);
    } elseif (is_array($cached) && isset($cached['prices']['Silver'])) {
        $final_silver = $cached['prices']['Silver'];
    } else {
        $final_silver = 0.6;
    }

    $final = ['Gold'=>$final_gold,'Platinum'=>$final_platinum,'Silver'=>$final_silver];
    @file_put_contents(CACHE_FILE, json_encode(['date'=>$week,'prices'=>$final], JSON_PRETTY_PRINT));
    return $final;
}

// -------------------------
// DIAMOND GRID loader (explicit escape param)
// -------------------------
function load_diamond_price_grid($path) {
    $rows = [];
    if (!file_exists($path)) return $rows;
    if (($h = fopen($path, 'r')) === false) return $rows;
    $hdr = fgetcsv($h, 0, ',', '"', '\\');
    if ($hdr === false) { fclose($h); return $rows; }
    $hdr_norm = array_map(function($x){ return strtolower(trim($x)); }, $hdr);
    $required = ['shape','clarity','color','carat_start','carat_end','price_per_carat'];
    foreach ($required as $r) if (!in_array($r, $hdr_norm, true)) { fclose($h); throw new Exception("Diamond CSV missing column: $r"); }
    while (($row = fgetcsv($h, 0, ',', '"', '\\')) !== false) {
        if ($row === null || count($row) === 0) continue;
        $rec = [];
        foreach ($hdr_norm as $i => $col) $rec[$col] = isset($row[$i]) ? $row[$i] : '';
        try {
            $shape = strtoupper(trim($rec['shape']));
            $clarity = strtoupper(trim($rec['clarity']));
            $color = strtoupper(trim($rec['color']));
            $start = floatval($rec['carat_start']);
            $end = floatval($rec['carat_end']);
            $price = floatval($rec['price_per_carat']);
            if ($start > $end) { $tmp = $start; $start = $end; $end = $tmp; }
            $rows[] = ['shape'=>$shape,'clarity'=>$clarity,'color'=>$color,'start'=>$start,'end'=>$end,'price'=>$price];
        } catch (Exception $e) { continue; }
    }
    fclose($h);
    return $rows;
}

// -------------------------
// PRODUCTS loader (explicit escape param)
// -------------------------
function load_products($path) {
    $rows = [];
    if (!file_exists($path)) throw new Exception("Products file not found: $path");
    if (($h = fopen($path,'r')) === false) throw new Exception("Failed to open products file");
    $hdr = fgetcsv($h, 0, ',', '"', '\\');
    if ($hdr === false) { fclose($h); throw new Exception("Empty products CSV"); }
    $hdr_norm = array_map('trim', $hdr);
    while (($r = fgetcsv($h, 0, ',', '"', '\\')) !== false) {
        if ($r === null || (count($r) === 1 && trim($r[0]) === '')) continue;
        if (count($r) < count($hdr_norm)) $r = array_pad($r, count($hdr_norm), '');
        $rec = array_combine($hdr_norm, $r);
        if (!$rec) continue;
        $rows[] = $rec;
    }
    fclose($h);
    return $rows;
}

// -------------------------
// Helpers: grid lookup
// -------------------------
function get_price_per_carat_from_grid($grid, $shape, $clarity, $color, $carat) {
    $shape = $shape ?: 'BR'; $clarity = $clarity ?: 'I3'; $color = $color ?: 'H';
    $carat = floatval($carat);
    foreach ($grid as $r) {
        if ($r['shape']===strtoupper($shape) && $r['clarity']===strtoupper($clarity) && $r['color']===strtoupper($color)) {
            if ($r['start'] <= $carat && $carat <= $r['end']) return $r['price'];
        }
    }
    foreach ($grid as $r) {
        if ($r['shape']===strtoupper($shape) && $r['color']===strtoupper($color)) {
            if ($r['start'] <= $carat && $carat <= $r['end']) return $r['price'];
        }
    }
    $cands = array_filter($grid, function($r) use ($color){ return $r['color'] === strtoupper($color); });
    if (count($cands)>0) {
        $best = null; $bestd = null;
        foreach ($cands as $r) {
            $mid = ($r['start'] + $r['end'])/2.0;
            $d = abs($mid - $carat);
            if ($best === null || $d < $bestd) { $best = $r; $bestd = $d; }
        }
        if ($best) return $best['price'];
    }
    return null;
}

// -------------------------
// extract weights
// -------------------------
function extract_weights($details_str) {
    $parsed = try_parse_details_json($details_str);
    $metal_weight = 0.0; $total_ctw = 0.0; $diamond_qty = 0; $source_type = 'natural';
    if (is_array($parsed)) {
        $specs = isset($parsed['Specifications']) && is_array($parsed['Specifications']) ? $parsed['Specifications'] : [];
        if (isset($specs['Item Weight'])) $metal_weight = parse_fraction_or_float($specs['Item Weight']) ?: $metal_weight;
        if (isset($specs['ItemWeight'])) $metal_weight = parse_fraction_or_float($specs['ItemWeight']) ?: $metal_weight;
        $stones = isset($parsed['Stone(s)']) ? $parsed['Stone(s)'] : null;
        if (is_array($stones)) {
            if (isset($stones['Carat Weight'])) $total_ctw = parse_fraction_or_float($stones['Carat Weight']) ?: $total_ctw;
            if (isset($stones['CaratWeight'])) $total_ctw = parse_fraction_or_float($stones['CaratWeight']) ?: $total_ctw;
            if (isset($stones['Quantity'])) $diamond_qty = intval(parse_fraction_or_float($stones['Quantity']) ?: $diamond_qty);
            if (isset($stones['quantity'])) $diamond_qty = intval(parse_fraction_or_float($stones['quantity']) ?: $diamond_qty);
        }
        if (isset($parsed['source'])) $source_type = $parsed['source'];
    }
    return ['metal_weight'=>$metal_weight,'total_diamond_ctw'=>$total_ctw,'diamond_quantity'=>$diamond_qty,'diamond_source'=>$source_type];
}

// -------------------------
// retail calc
// -------------------------
function calculate_retail_price_php($product, $price_grid, $metal_prices, $gold_karat=18, $making_charge_per_g=20, $markup_pct=15) {
    $details = isset($product['details']) ? $product['details'] : null;
    $weights = extract_weights($details);
    $metal_weight = $weights['metal_weight'];
    $total_ctw = $weights['total_diamond_ctw'];
    $diamond_quantity = $weights['diamond_quantity'] ?: 0;
    $diamond_source = $weights['diamond_source'] ?: 'natural';

    if ($diamond_quantity == 0) $diamond_quantity = 1;
    $per_stone_carat = $diamond_quantity > 0 ? ($total_ctw / $diamond_quantity) : $total_ctw;
    if (($per_stone_carat == 0 || abs($per_stone_carat) < 1e-9) && $total_ctw == 0) {
        $p = parse_fraction_or_float($product['name'] ?? '');
        $per_stone_carat = $p ?: 0.0;
    }

    $parsed = try_parse_details_json($details);
    $clarity = null; $color = null; $metal_type = null;
    if (is_array($parsed)) {
        $st = isset($parsed['Stone(s)']) ? $parsed['Stone(s)'] : null;
        if (is_array($st)) {
            if (isset($st['Clarity'])) $clarity = $st['Clarity'];
            if (isset($st['clarity'])) $clarity = $st['clarity'];
            if (isset($st['Color'])) $color = $st['Color'];
            if (isset($st['color'])) $color = $st['color'];
        }
        $mt = isset($parsed['Metal(s)']) ? $parsed['Metal(s)'] : null;
        if (is_array($mt) && isset($mt['Metal'])) $metal_type = $mt['Metal'];
    }

    if (!$clarity) $clarity = detect_clarity_from_text($product['name'] ?? '') ?: detect_clarity_from_text($details) ?: 'I3';
    if (!$color) $color = detect_color_from_text($product['name'] ?? '') ?: detect_color_from_text($details) ?: 'H';

    $price_per_ct = get_price_per_carat_from_grid($price_grid, 'BR', $clarity, $color, $per_stone_carat);
    if ($price_per_ct === null) $price_per_ct = (strtolower($diamond_source) == 'lab') ? 400 : 1500;
    $diamond_cost = $price_per_ct * $per_stone_carat * $diamond_quantity;

    $gold_prices = isset($metal_prices['Gold']) ? $metal_prices['Gold'] : [];
    $platinum_price_per_g = isset($metal_prices['Platinum']) ? $metal_prices['Platinum'] : null;

    $use_platinum = ($metal_type && stripos($metal_type,'platinum') !== false);

    if ($use_platinum && $platinum_price_per_g !== null) {
        $metal_price_per_g = $platinum_price_per_g;
    } else {
        $gold_key = $gold_karat . 'K';
        $metal_price_per_g = isset($gold_prices[$gold_key]) ? $gold_prices[$gold_key] : (count($gold_prices)>0 ? array_values($gold_prices)[0] : 70.0);
    }

    $metal_weight_used = $metal_weight > 0 ? $metal_weight : ($total_ctw * 1.5);
    $metal_cost = $metal_weight_used * $metal_price_per_g;
    $making_charge = $metal_weight_used * $making_charge_per_g;
    $base_price = $metal_cost + $making_charge + $diamond_cost;
    $final_price = round($base_price * (1 + ($markup_pct/100)), 2);

    return [
        'final_price'=>$final_price,
        'breakdown'=>[
            'total_ctw'=>$total_ctw,
            'diamond_quantity'=>$diamond_quantity,
            'per_stone_carat'=>$per_stone_carat,
            'clarity_used'=>$clarity,
            'color_used'=>$color,
            'price_per_ct_used'=>$price_per_ct,
            'diamond_cost'=>$diamond_cost,
            'metal_type_detected'=>$metal_type?:'Gold',
            'metal_price_per_g'=>$metal_price_per_g,
            'metal_weight_used_g'=>$metal_weight_used,
            'metal_cost'=>$metal_cost,
            'making_charge'=>$making_charge,
            'base_price'=>$base_price,
            'markup_pct'=>$markup_pct,
            'final_price'=>$final_price,
            'diamond_source'=>$diamond_source
        ]
    ];
}

// -------------------------
// Entrypoint: CLI or Web
// -------------------------
$cli = (php_sapi_name() === 'cli');
$params = [];
if ($cli) {
    foreach ($argv as $arg) {
        if (strpos($arg,'=') !== false) {
            [$k,$v] = explode('=',$arg,2);
            $params[$k] = $v;
        } elseif (strpos($arg,'--') === 0) {
            $params[substr($arg,2)] = true;
        }
    }
}

$products_file = $cli ? ($params['products'] ?? 'poc_gemgem.csv') : ($_GET['products'] ?? 'poc_gemgem.csv');
$prices_file = $cli ? ($params['prices'] ?? DEFAULT_PRICE_GRID) : ($_GET['prices'] ?? DEFAULT_PRICE_GRID);
$gold_karat = $cli ? intval($params['karat'] ?? 18) : intval($_GET['karat'] ?? 18);
$making_charge = $cli ? floatval($params['making'] ?? 20.0) : floatval($_GET['making'] ?? 20.0);
$markup_pct = $cli ? floatval($params['markup'] ?? 15.0) : floatval($_GET['markup'] ?? 15.0);

try {
    $products = load_products($products_file);
} catch (Exception $e) {
    http_response_code(500);
    echo "Products load error: " . htmlspecialchars($e->getMessage());
    exit;
}

try {
    $price_grid = load_diamond_price_grid($prices_file);
} catch (Exception $e) {
    $price_grid = [];
}

$metal_prices = get_metal_prices_per_gram_usd($METAL_API_KEY);

if ($cli) {
    $out = [];
    foreach ($products as $prod) {
        $r = calculate_retail_price_php($prod, $price_grid, $metal_prices, $gold_karat, $making_charge, $markup_pct);
        $gem_price = parse_fraction_or_float($prod['price'] ?? null) ?: 0.0;
        $retail = $r['final_price'];
        $savings_signed = $retail - $gem_price;
        $savings_amount = $savings_signed > 0 ? $savings_signed : 0.0;
        $loss_amount = $savings_signed < 0 ? -$savings_signed : 0.0;
        $pct = $retail>0 ? ($savings_signed / $retail * 100) : 0;
        $out[] = ['listing_id'=>$prod['listing_id'],'name'=>$prod['name'],'gemgem_price'=>$gem_price,'retail_est'=>$retail,'savings'=>$savings_amount,'loss'=>$loss_amount,'pct'=>$pct,'breakdown'=>$r['breakdown']];
    }
    echo json_encode($out, JSON_PRETTY_PRINT);
    exit;
}

// Web UI
$idx = isset($_GET['i']) ? intval($_GET['i']) : 0;
if ($idx < 0) $idx = 0;
if ($idx >= count($products)) $idx = 0;
$product = $products[$idx];
$result = calculate_retail_price_php($product, $price_grid, $metal_prices, $gold_karat, $making_charge, $markup_pct);
$gemgem_price = parse_fraction_or_float($product['price'] ?? null) ?: 0.0;
$retail_est = $result['final_price'];
$savings_signed = $retail_est - $gemgem_price;
$savings_amount = $savings_signed > 0 ? $savings_signed : 0.0;
$loss_amount = $savings_signed < 0 ? -$savings_signed : 0.0;
$pct = $retail_est>0 ? ($savings_signed / $retail_est * 100) : 0.0;
?>
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>GemGem Pricing - PHP Report</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
  <style> body{font-family:Arial,Helvetica,sans-serif;margin:18px} .container{max-width:900px;margin:auto} .panel{border:1px solid #ddd;padding:12px;border-radius:6px;margin-top:12px} pre{background:#f6f6f6;padding:10px;overflow:auto}</style>
</head>
<body>
<div class="container">
  <h2>GemGem Pricing — PHP report</h2>
  <form method="get" action="">
    <label>Product:
      <select name="i" onchange="this.form.submit()">
        <?php foreach ($products as $k=>$p): $sel = ($k== $idx)?'selected':''; ?>
          <option value="<?=htmlspecialchars($k)?>" <?= $sel ?>><?=htmlspecialchars($p['name'])?> (<?=$p['listing_id']?>)</option>
        <?php endforeach; ?>
      </select>
    </label>
    <label>Gold karat:<input name="karat" type="number" value="<?=htmlspecialchars($gold_karat)?>" min="10" max="24" /></label>
    <label>Making ($/g):<input name="making" type="number" step="0.1" value="<?=htmlspecialchars($making_charge)?>" /></label>
    <label>Markup (%):<input name="markup" type="number" step="0.1" value="<?=htmlspecialchars($markup_pct)?>" /></label>
    <button type="submit">Recalc</button>
  </form>

  <div class="panel"><h3>Normalized product</h3><pre><?=htmlspecialchars(json_encode($result['breakdown'], JSON_PRETTY_PRINT))?></pre></div>

  <div class="panel">
    <h3>Comparison</h3>
    <canvas id="barChart" width="700" height="250"></canvas>
    <script>
      const labels = ["GemGem","Retail Estimate","<?= ($savings_signed >= 0) ? 'Savings' : 'Loss' ?>"];
      const vals = [<?=json_encode($gemgem_price)?>, <?=json_encode($retail_est)?>, <?=json_encode($savings_signed)?>];
      const colors = ["#2f6bce","#ff9f40", <?= $savings_signed >=0 ? '"#28a745"' : '"#d9534f"' ?>];
      const data = { labels: labels, datasets: [{ label: 'USD', data: vals, backgroundColor: colors }] };
      const config = { type: 'bar', data, options: { plugins: { legend: { display: false } }, scales: { y: { beginAtZero: true } } } };
      new Chart(document.getElementById('barChart'), config);
    </script>

    <p><strong>GemGem price:</strong> $<?=number_format($gemgem_price,2)?> &nbsp;|&nbsp; <strong>Retail estimate:</strong> $<?=number_format($retail_est,2)?></p>
    <?php if ($savings_signed >= 0): ?>
      <h4 style="color:green">Savings (GemGem cheaper): $<?=number_format($savings_amount,2)?> (<?=number_format($pct,1)?>%)</h4>
    <?php else: ?>
      <h4 style="color:red">Loss (GemGem &gt; Retail): $<?=number_format($loss_amount,2)?> (<?=number_format($pct,1)?>%)</h4>
    <?php endif; ?>
  </div>

  <div class="panel"><h3>Metal prices (cached / live):</h3><pre><?=htmlspecialchars(json_encode($metal_prices, JSON_PRETTY_PRINT))?></pre></div>
  <div class="panel"><h3>Diamond price grid rows (count): <?=count($price_grid)?></h3></div>

  <div class="panel"><h3>Full breakdown</h3><pre><?=htmlspecialchars(json_encode($result['breakdown'], JSON_PRETTY_PRINT))?></pre></div>

  <p style="font-size:0.9em;color:#666">Note: Provide GemGem CSV and Diamond price CSV in the app folder or pass them via GET parameters "products" and "prices". The app writes a canonical cache file <?=htmlspecialchars(CACHE_FILE)?></p>
</div>
</body>
</html>
