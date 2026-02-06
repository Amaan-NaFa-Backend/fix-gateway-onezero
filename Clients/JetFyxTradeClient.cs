using System;
using StackExchange.Redis;
using System.Threading.Tasks;
using Newtonsoft.Json;
using System.Collections.Generic;
using System.Linq;

// ===================================================================================
// JETFYX TRADE CLIENT - WITH ORDER TRACKING & POSITION MANAGEMENT
// ===================================================================================

namespace JetFyxClient
{
    public class JetFyxOrderRequest
    {
        [JsonProperty("ClOrdID")]
        public string ClOrdID { get; set; } = "";
        public string Symbol { get; set; } = "";
        public string Side { get; set; } = "";
        public decimal Quantity { get; set; }

        public string OrderType { get; set; } = "Market";
        public decimal Price { get; set; } = 0;
        public string TimeInForce { get; set; } = "FOK";

        public string OrigClOrdID { get; set; } = "";
        public string RequestType { get; set; } = "New";
    }

    public class TradeUpdate
    {
        public string ClOrdID { get; set; } = "";
        public string OrderID { get; set; } = "";
        public string Status { get; set; } = "";
        public string Reason { get; set; } = "";
        public DateTime Timestamp { get; set; }

        // AvgPx is the canonical field from gateway
        public decimal AvgPx { get; set; }
        // Price kept for backward compat (maps to AvgPx if AvgPx is 0)
        public decimal Price { get; set; }

        // Conformance fields
        public string ExecType { get; set; } = "";
        public char ExecTypeRaw { get; set; }
        public char OrdStatusRaw { get; set; }
        public string Symbol { get; set; } = "";
        public string Side { get; set; } = "";
        public char SideRaw { get; set; }
        public decimal OrderQty { get; set; }
        public decimal LastPx { get; set; }
        public decimal LastQty { get; set; }
        public decimal CumQty { get; set; }
        public decimal LeavesQty { get; set; }
        public string OrdType { get; set; } = "";
        public string TimeInForce { get; set; } = "";
        public int OrdRejReason { get; set; } = -1;
        public string OrdRejReasonText { get; set; } = "";
        public string OrigClOrdID { get; set; } = "";

        // Helper: get best price (AvgPx preferred, fallback to Price)
        public decimal FillPrice => AvgPx > 0 ? AvgPx : Price;
    }

    // ========================================================================
    // LOCAL ORDER TRACKER - Stores your filled orders
    // ========================================================================
    public class TrackedOrder
    {
        public string ClOrdID { get; set; } = "";      // Your ID
        public string OrderID { get; set; } = "";      // Broker's ID
        public string Symbol { get; set; } = "";
        public string Side { get; set; } = "";         // Buy or Sell
        public decimal Quantity { get; set; }          // In units
        public decimal QuantityLots { get; set; }      // In lots (for display)
        public decimal FilledPrice { get; set; }
        public DateTime FilledTime { get; set; }
        public bool IsClosed { get; set; } = false;    // Locally tracked
    }

    class Program
    {
        // Configuration
        private const string StreamName = "trade_stream";
        private static string LastEntryId = "0-0";

        // ====================================================================
        // ORDER TRACKER - Stores all your filled orders
        // ====================================================================
        private static List<TrackedOrder> OpenOrders = new List<TrackedOrder>();
        private static Dictionary<string, JetFyxOrderRequest> PendingOrders = new Dictionary<string, JetFyxOrderRequest>();
        
        // Tracks close orders: CloseOrderClOrdID -> Original TrackedOrder
        private static Dictionary<string, TrackedOrder> CloseOrders = new Dictionary<string, TrackedOrder>();
        
        // P&L Tracking
        private static decimal TotalPnL = 0m;
        private static List<(TrackedOrder Original, decimal ExitPrice, decimal PnL)> ClosedTrades = new List<(TrackedOrder, decimal, decimal)>();

        // ====================================================================
        // CONTRACT SIZES
        // ====================================================================
        static decimal GetContractSize(string symbol)
        {
            symbol = symbol.ToUpper();
            if (symbol.Contains("XAU") || symbol.Contains("XAG")) return 100m;
            if (symbol.Contains("US30") || symbol.Contains("NAS100") || symbol.Contains("GER30")) return 1m;
            if (symbol.Contains("WTI") || symbol.Contains("BRENT")) return 1000m;
            return 100000m; // Forex
        }

        // ====================================================================
        // P&L CALCULATION
        // ====================================================================
        static decimal CalculatePnL(TrackedOrder position, decimal exitPrice)
        {
            // For BUY: P&L = (Exit - Entry) × Quantity
            // For SELL: P&L = (Entry - Exit) × Quantity
            
            decimal priceDiff;
            if (position.Side == "Buy")
            {
                priceDiff = exitPrice - position.FilledPrice;
            }
            else // Sell (short)
            {
                priceDiff = position.FilledPrice - exitPrice;
            }
            
            // P&L in USD
            // For forex pairs ending in USD (EURUSD, GBPUSD): P&L = priceDiff × units
            // For pairs not ending in USD: would need conversion (simplified here)
            decimal pnl = priceDiff * position.Quantity;
            
            return Math.Round(pnl, 2);
        }

        static async Task Main(string[] args)
        {
            string vmIpAddress = "135.235.247.163";
            string connectionString = $"{vmIpAddress}:6379,password=JetFyx2026";

            Console.Title = "JetFyx Trade Client - With Position Tracking";
            Console.WriteLine($"[SYSTEM] Connecting to JetFyx Engine @ {vmIpAddress}...");

            try
            {
                var redis = await ConnectionMultiplexer.ConnectAsync(connectionString);
                var db = redis.GetDatabase();

                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine("[SUCCESS] Connected. Ready to Trade.");
                Console.ResetColor();

                // Start Background Listener
                _ = Task.Run(async () => await ReadUpdatesFromStream(db));

                // Main Menu Loop
                while (true)
                {
                    Console.WriteLine("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
                    Console.WriteLine("[1] BUY    - Open Long Position");
                    Console.WriteLine("[2] SELL   - Open Short Position");
                    Console.WriteLine("[3] CLOSE  - Close an Existing Position");
                    Console.WriteLine("[4] VIEW   - View Open Positions");
                    Console.WriteLine("[5] CANCEL - Cancel Pending Order (5.g)");
                    Console.WriteLine("[6] POS    - Request Positions (8.a)");
                    Console.WriteLine("[7] COLL   - Request Collateral (8.b)");
                    Console.WriteLine("[Q] Quit");
                    Console.WriteLine("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
                    Console.Write(" > ");

                    var keyInfo = Console.ReadKey(true);
                    var key = keyInfo.Key;

                    if (key == ConsoleKey.Q) break;
                    else if (key == ConsoleKey.D1) await OpenPosition(db, "Buy");
                    else if (key == ConsoleKey.D2) await OpenPosition(db, "Sell");
                    else if (key == ConsoleKey.D3) await ClosePosition(db);
                    else if (key == ConsoleKey.D4) ViewOpenPositions();
                    else if (key == ConsoleKey.D5) await CancelPendingOrder(db);
                    else if (key == ConsoleKey.D6) await RequestPositions(db);
                    else if (key == ConsoleKey.D7) await RequestCollateral(db);
                }
            }
            catch (Exception ex)
            {
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"[ERROR] {ex.Message}");
                Console.ResetColor();
            }
        }

        // ========================================================================
        // STREAM READER - Updates local order tracker
        // ========================================================================
        static async Task ReadUpdatesFromStream(IDatabase db)
        {
            Console.WriteLine($"\n[LISTENER] Monitoring Stream '{StreamName}' for updates...\n");

            try
            {
                var info = await db.StreamInfoAsync(StreamName);
                LastEntryId = info.LastEntry.Id.ToString() ?? "0-0";
            }
            catch { LastEntryId = "0-0"; }

            while (true)
            {
                try
                {
                    var entries = await db.StreamReadAsync(StreamName, LastEntryId, count: 5);

                    if (entries != null && entries.Length > 0)
                    {
                        foreach (var entry in entries)
                        {
                            LastEntryId = entry.Id.ToString() ?? LastEntryId;

                            if (entry.Values.Length == 0) continue;
                            var jsonField = entry.Values[0];
                            string? json = jsonField.Value.ToString();

                            if (string.IsNullOrEmpty(json)) continue;

                            Console.WriteLine();
                            Console.ForegroundColor = ConsoleColor.DarkGray;
                            Console.WriteLine($"[RAW] {json}");
                            Console.ResetColor();

                            var update = JsonConvert.DeserializeObject<TradeUpdate>(json);
                            if (update == null) continue;

                            // =====================================================
                            // UPDATE LOCAL ORDER TRACKER ON FILL
                            // =====================================================
                            if (update.Status == "Filled")
                            {
                                // CHECK 1: Is this a CLOSE order?
                                if (CloseOrders.ContainsKey(update.ClOrdID))
                                {
                                    var originalPosition = CloseOrders[update.ClOrdID];
                                    decimal exitPrice = update.FillPrice;

                                    // Calculate P&L
                                    decimal pnl = CalculatePnL(originalPosition, exitPrice);
                                    TotalPnL += pnl;
                                    
                                    // Store closed trade
                                    ClosedTrades.Add((originalPosition, exitPrice, pnl));
                                    
                                    // Remove from close orders tracking
                                    CloseOrders.Remove(update.ClOrdID);
                                    PendingOrders.Remove(update.ClOrdID);
                                    
                                    // Display P&L
                                    Console.ForegroundColor = pnl >= 0 ? ConsoleColor.Green : ConsoleColor.Red;
                                    Console.WriteLine($"\n╔══════════════════════════════════════════════════════════╗");
                                    Console.WriteLine($"║  POSITION CLOSED - P&L REPORT                            ║");
                                    Console.WriteLine($"╠══════════════════════════════════════════════════════════╣");
                                    Console.WriteLine($"║  Symbol:      {originalPosition.Symbol,-10}                            ║");
                                    Console.WriteLine($"║  Side:        {originalPosition.Side,-10}                            ║");
                                    Console.WriteLine($"║  Lots:        {originalPosition.QuantityLots,-10:F2}                            ║");
                                    Console.WriteLine($"║  Entry:       {originalPosition.FilledPrice,-12:F5}                        ║");
                                    Console.WriteLine($"║  Exit:        {exitPrice,-12:F5}                        ║");
                                    Console.WriteLine($"║  P&L:         {(pnl >= 0 ? "+" : "")}{pnl,-10:F2} USD                       ║");
                                    Console.WriteLine($"╠══════════════════════════════════════════════════════════╣");
                                    Console.WriteLine($"║  Total P&L:   {(TotalPnL >= 0 ? "+" : "")}{TotalPnL,-10:F2} USD                       ║");
                                    Console.WriteLine($"╚══════════════════════════════════════════════════════════╝");
                                    Console.ResetColor();
                                }
                                // CHECK 2: Is this a NEW position order?
                                else if (PendingOrders.ContainsKey(update.ClOrdID))
                                {
                                    var originalOrder = PendingOrders[update.ClOrdID];
                                    
                                    var tracked = new TrackedOrder
                                    {
                                        ClOrdID = update.ClOrdID,
                                        OrderID = update.OrderID,
                                        Symbol = originalOrder.Symbol,
                                        Side = originalOrder.Side,
                                        Quantity = originalOrder.Quantity,
                                        QuantityLots = originalOrder.Quantity / GetContractSize(originalOrder.Symbol),
                                        FilledPrice = update.FillPrice,
                                        FilledTime = DateTime.Now,
                                        IsClosed = false
                                    };

                                    OpenOrders.Add(tracked);
                                    PendingOrders.Remove(update.ClOrdID);

                                    Console.ForegroundColor = ConsoleColor.Green;
                                    Console.WriteLine($"[TRACKED] Added to open positions: {tracked.Side} {tracked.QuantityLots} lots {tracked.Symbol} @ {tracked.FilledPrice}");
                                    Console.ResetColor();
                                }
                            }

                            // Print status
                            ConsoleColor color = update.Status switch
                            {
                                "Filled" => ConsoleColor.Green,
                                "PendingNew" => ConsoleColor.Cyan,
                                "Rejected" => ConsoleColor.Red,
                                "Cancelled" => ConsoleColor.Magenta,
                                _ => ConsoleColor.Yellow
                            };

                            Console.ForegroundColor = color;
                            Console.WriteLine($"[EXECUTION] {update.Status.ToUpper()} | ExecType: {update.ExecType} | ClOrdID: {update.ClOrdID} | OrderID: {update.OrderID}");
                            if (update.FillPrice > 0) Console.WriteLine($"  AvgPx: {update.FillPrice} | LastPx: {update.LastPx} | CumQty: {update.CumQty}");
                            if (!string.IsNullOrEmpty(update.Symbol)) Console.WriteLine($"  Symbol: {update.Symbol} | Side: {update.Side} | OrdType: {update.OrdType} | TIF: {update.TimeInForce}");
                            if (update.OrdRejReason >= 0) Console.WriteLine($"  OrdRejReason: {update.OrdRejReason} ({update.OrdRejReasonText})");
                            if (!string.IsNullOrEmpty(update.Reason)) Console.WriteLine($"  Reason: {update.Reason}");
                            Console.ResetColor();
                            Console.Write(" > ");
                        }
                    }
                    else { await Task.Delay(100); }
                }
                catch (Exception) { await Task.Delay(1000); }
            }
        }

        // ========================================================================
        // OPEN POSITION (BUY or SELL)
        // ========================================================================
        static async Task OpenPosition(IDatabase db, string side)
        {
            Console.WriteLine($"\n━━━ OPEN {side.ToUpper()} POSITION ━━━");

            Console.Write("Symbol [EURUSD]: ");
            string? inputSymbol = Console.ReadLine();
            string symbol = string.IsNullOrWhiteSpace(inputSymbol) ? "EURUSD" : inputSymbol.ToUpper();

            Console.Write("Quantity in LOTS [0.01]: ");
            string? inputQty = Console.ReadLine();
            string qtyStr = string.IsNullOrWhiteSpace(inputQty) ? "0.01" : inputQty;

            if (!decimal.TryParse(qtyStr, out decimal lots)) lots = 0.01m;
            if (lots <= 0) { Console.WriteLine("[ERROR] Quantity must be > 0"); return; }

            decimal multiplier = GetContractSize(symbol);
            decimal units = lots * multiplier;

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[CALC] {lots} Lots x {multiplier} = {units} Units");
            Console.ResetColor();

            var order = new JetFyxOrderRequest
            {
                ClOrdID = Guid.NewGuid().ToString("N")[..8],
                Symbol = symbol,
                Side = side,
                Quantity = units,
                OrderType = "Market",
                TimeInForce = "FOK",
                RequestType = "New"
            };

            // Track pending order
            PendingOrders[order.ClOrdID] = order;

            try
            {
                string json = JsonConvert.SerializeObject(order);
                var streamId = await db.StreamAddAsync("trades:requests", "order", json);

                Console.ForegroundColor = ConsoleColor.Green;
                Console.WriteLine($"\n✓ [SENT] {side} {lots} lots {symbol} | ClOrdID={order.ClOrdID}");
                Console.WriteLine($"  Waiting for fill confirmation...");
                Console.ResetColor();
            }
            catch (Exception ex)
            {
                PendingOrders.Remove(order.ClOrdID);
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"\n✗ [ERROR] {ex.Message}");
                Console.ResetColor();
            }
        }

        // ========================================================================
        // VIEW OPEN POSITIONS
        // ========================================================================
        static void ViewOpenPositions()
        {
            var openOnly = OpenOrders.Where(o => !o.IsClosed).ToList();

            Console.WriteLine("\n━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
            Console.WriteLine($"{"#",-3} {"ClOrdID",-10} {"OrderID",-12} {"Symbol",-8} {"Side",-5} {"Lots",-8} {"Price",-12} {"Time",-20}");
            Console.WriteLine("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

            if (openOnly.Count == 0)
            {
                Console.WriteLine("  No open positions.");
            }
            else
            {
                for (int i = 0; i < openOnly.Count; i++)
                {
                    var o = openOnly[i];
                    ConsoleColor sideColor = o.Side == "Buy" ? ConsoleColor.Green : ConsoleColor.Red;
                    Console.ForegroundColor = sideColor;
                    Console.WriteLine($"{i + 1,-3} {o.ClOrdID,-10} {o.OrderID,-12} {o.Symbol,-8} {o.Side,-5} {o.QuantityLots,-8:F2} {o.FilledPrice,-12:F5} {o.FilledTime:yyyy-MM-dd HH:mm:ss}");
                    Console.ResetColor();
                }
            }
            Console.WriteLine("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━\n");
        }

        // ========================================================================
        // CLOSE POSITION - Send opposite order
        // ========================================================================
        static async Task ClosePosition(IDatabase db)
        {
            var openOnly = OpenOrders.Where(o => !o.IsClosed).ToList();

            if (openOnly.Count == 0)
            {
                Console.WriteLine("\n[INFO] No open positions to close.");
                return;
            }

            Console.WriteLine("\n━━━ CLOSE POSITION ━━━");
            ViewOpenPositions();

            Console.Write("Enter position # to close (or 'all' for symbol): ");
            string? input = Console.ReadLine();

            if (string.IsNullOrWhiteSpace(input)) return;

            if (int.TryParse(input, out int posNum) && posNum > 0 && posNum <= openOnly.Count)
            {
                // Close specific position
                var toClose = openOnly[posNum - 1];
                await SendCloseOrder(db, toClose);
            }
            else if (input.ToLower() == "all")
            {
                Console.Write("Symbol to close all positions for: ");
                string? symbolInput = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(symbolInput)) return;

                var symbolPositions = openOnly.Where(o => o.Symbol.Equals(symbolInput, StringComparison.OrdinalIgnoreCase)).ToList();
                
                foreach (var pos in symbolPositions)
                {
                    await SendCloseOrder(db, pos);
                    await Task.Delay(100); // Small delay between orders
                }
            }
            else
            {
                Console.WriteLine("[ERROR] Invalid selection.");
            }
        }

        // ========================================================================
        // SEND CLOSE ORDER - Opposite side, same quantity
        // ========================================================================
        static async Task SendCloseOrder(IDatabase db, TrackedOrder position)
        {
            // CLOSE = Send OPPOSITE side order
            string closeSide = position.Side == "Buy" ? "Sell" : "Buy";

            var closeOrder = new JetFyxOrderRequest
            {
                ClOrdID = Guid.NewGuid().ToString("N")[..8],
                Symbol = position.Symbol,
                Side = closeSide,                    // OPPOSITE SIDE!
                Quantity = position.Quantity,        // Same quantity
                OrderType = "Market",
                TimeInForce = "FOK",
                RequestType = "New"                  // Still a NEW order (not cancel)
            };

            // Track pending AND link to original position
            PendingOrders[closeOrder.ClOrdID] = closeOrder;
            CloseOrders[closeOrder.ClOrdID] = position;  // Link close order to original position

            try
            {
                string json = JsonConvert.SerializeObject(closeOrder);
                var streamId = await db.StreamAddAsync("trades:requests", "order", json);

                // Mark as closed locally (optimistic)
                position.IsClosed = true;

                Console.ForegroundColor = ConsoleColor.Magenta;
                Console.WriteLine($"\n[CLOSE SENT] {closeSide} {position.QuantityLots} lots {position.Symbol}");
                Console.WriteLine($"  Closing position: {position.Side} @ {position.FilledPrice}");
                Console.WriteLine($"  ClOrdID: {closeOrder.ClOrdID}");
                Console.ResetColor();
            }
            catch (Exception ex)
            {
                PendingOrders.Remove(closeOrder.ClOrdID);
                Console.ForegroundColor = ConsoleColor.Red;
                Console.WriteLine($"\n[ERROR] {ex.Message}");
                Console.ResetColor();
            }
        }

        // ========================================================================
        // CANCEL PENDING ORDER - Conformance 5.g
        // ========================================================================
        static async Task CancelPendingOrder(IDatabase db)
        {
            var pendingList = PendingOrders.ToList();

            if (pendingList.Count == 0)
            {
                // Allow manual cancel by ClOrdID
                Console.Write("\nEnter ClOrdID to cancel: ");
                string? clOrdID = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(clOrdID)) return;

                Console.Write("Symbol: ");
                string? symbol = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(symbol)) return;

                Console.Write("Side (Buy/Sell): ");
                string? side = Console.ReadLine();
                if (string.IsNullOrWhiteSpace(side)) return;

                Console.Write("Quantity (units): ");
                string? qtyInput = Console.ReadLine();
                if (!decimal.TryParse(qtyInput, out decimal qty)) return;

                var cancelReq = new JetFyxOrderRequest
                {
                    ClOrdID = Guid.NewGuid().ToString("N")[..8],
                    OrigClOrdID = clOrdID,
                    Symbol = symbol.ToUpper(),
                    Side = side,
                    Quantity = qty,
                    RequestType = "Cancel"
                };

                string json = JsonConvert.SerializeObject(cancelReq);
                await db.StreamAddAsync("trades:requests", "order", json);

                Console.ForegroundColor = ConsoleColor.Yellow;
                Console.WriteLine($"[CANCEL SENT] OrigClOrdID={clOrdID} CancelID={cancelReq.ClOrdID}");
                Console.ResetColor();
                return;
            }

            Console.WriteLine("\n━━━ PENDING ORDERS ━━━");
            int i = 1;
            foreach (var kv in pendingList)
            {
                Console.WriteLine($"  [{i}] ClOrdID={kv.Key} | {kv.Value.Side} {kv.Value.Quantity} {kv.Value.Symbol}");
                i++;
            }

            Console.Write("Select # to cancel: ");
            string? input = Console.ReadLine();
            if (!int.TryParse(input, out int num) || num < 1 || num > pendingList.Count) return;

            var selected = pendingList[num - 1];
            var cancel = new JetFyxOrderRequest
            {
                ClOrdID = Guid.NewGuid().ToString("N")[..8],
                OrigClOrdID = selected.Key,
                Symbol = selected.Value.Symbol,
                Side = selected.Value.Side,
                Quantity = selected.Value.Quantity,
                RequestType = "Cancel"
            };

            string cancelJson = JsonConvert.SerializeObject(cancel);
            await db.StreamAddAsync("trades:requests", "order", cancelJson);

            Console.ForegroundColor = ConsoleColor.Yellow;
            Console.WriteLine($"[CANCEL SENT] OrigClOrdID={selected.Key} CancelID={cancel.ClOrdID}");
            Console.ResetColor();
        }

        // ========================================================================
        // REQUEST POSITIONS - Conformance 8.a
        // ========================================================================
        static async Task RequestPositions(IDatabase db)
        {
            Console.Write("\nAccount ID: ");
            string? account = Console.ReadLine();
            if (string.IsNullOrWhiteSpace(account)) return;

            var request = new { RequestType = "POSITIONS", Account = account };
            string json = JsonConvert.SerializeObject(request);
            await db.StreamAddAsync("trades:requests", "order", json);

            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"[SENT] Position Request for Account={account}");
            Console.WriteLine("  Responses will appear on the gateway console (position_stream).");
            Console.ResetColor();
        }

        // ========================================================================
        // REQUEST COLLATERAL - Conformance 8.b
        // ========================================================================
        static async Task RequestCollateral(IDatabase db)
        {
            Console.Write("\nAccount ID: ");
            string? account = Console.ReadLine();
            if (string.IsNullOrWhiteSpace(account)) return;

            var request = new { RequestType = "COLLATERAL", Account = account };
            string json = JsonConvert.SerializeObject(request);
            await db.StreamAddAsync("trades:requests", "order", json);

            Console.ForegroundColor = ConsoleColor.Cyan;
            Console.WriteLine($"[SENT] Collateral Inquiry for Account={account}");
            Console.WriteLine("  Responses will appear on the gateway console (collateral_stream).");
            Console.ResetColor();
        }
    }
}
