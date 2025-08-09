import time
import pandas as pd
from SmartApi import SmartConnect
import config
import logzero
from logzero import logger

# Configure logging
logzero.logfile("angel_broking_bot/bot.log", maxBytes=1e6, backupCount=3)

def login(api_key, client_code, password, totp):
    """
    Logs in to the Angel Broking API.
    """
    logger.info("Attempting to log in...")
    smart_api = SmartConnect(api_key)
    try:
        data = smart_api.generateSession(client_code, password, totp)
        if data['status'] and data['data']['jwtToken']:
            jwt_token = data['data']['jwtToken']
            smart_api.set_access_token(jwt_token)
            logger.info("Login successful!")
            return smart_api
        else:
            logger.error(f"Login failed: {data}")
            return None
    except Exception as e:
        logger.exception(f"An error occurred during login: {e}")
        return None

def get_historical_data(smart_api, symbol, timeframe):
    """
    Fetches historical data for a stock.
    NOTE: The method name 'getCandleData' and its parameters are based on common patterns.
          You might need to change them based on the actual SmartAPI documentation.
    """
    logger.info(f"Fetching historical data for {symbol} ({timeframe})...")
    try:
        from_date = (pd.to_datetime('today') - pd.DateOffset(days=365)).strftime('%Y-%m-%d %H:%M')
        to_date = pd.to_datetime('today').strftime('%Y-%m-%d %H:%M')

        params = {
            "exchange": "NSE",
            "symboltoken": symbol,
            "interval": timeframe.upper(),
            "fromdate": from_date,
            "todate": to_date
        }

        hist_data = smart_api.getCandleData(params)

        if hist_data["status"] and hist_data["data"]:
            df = pd.DataFrame(hist_data["data"], columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
            df['timestamp'] = pd.to_datetime(df['timestamp'])
            df.set_index('timestamp', inplace=True)
            logger.info("Historical data fetched successfully.")
            return df
        else:
            logger.error(f"Could not fetch historical data: {hist_data}")
            return None
    except Exception as e:
        logger.exception(f"An error occurred while fetching historical data: {e}")
        return None

def calculate_moving_averages(df, short_window=50, long_window=200):
    """
    Calculates the short-term and long-term moving averages.
    """
    df['short_mavg'] = df['close'].rolling(window=short_window, min_periods=1).mean()
    df['long_mavg'] = df['close'].rolling(window=long_window, min_periods=1).mean()
    return df

def check_crossover(df):
    """
    Checks for a moving average crossover and returns a signal ('buy', 'sell', or None).
    """
    last_two = df.iloc[-2:]

    if last_two['short_mavg'].iloc[0] < last_two['long_mavg'].iloc[0] and \
       last_two['short_mavg'].iloc[1] > last_two['long_mavg'].iloc[1]:
        return 'buy'
    elif last_two['short_mavg'].iloc[0] > last_two['long_mavg'].iloc[0] and \
         last_two['short_mavg'].iloc[1] < last_two['long_mavg'].iloc[1]:
        return 'sell'
    else:
        return None

def place_order(smart_api, symbol, signal, quantity=1):
    """
    Places a buy or sell order.
    NOTE: The method name 'placeOrder' and its parameters are assumed.
          You might need to change them based on the actual SmartAPI documentation.
    """
    logger.info(f"Placing {signal} order for {quantity} of {symbol}...")
    try:
        params = {
            "variety": "NORMAL",
            "tradingsymbol": symbol,
            "symboltoken": "SBIN-EQ", # This needs to be fetched dynamically
            "transactiontype": signal.upper(),
            "exchange": "NSE",
            "ordertype": "MARKET",
            "producttype": "INTRADAY",
            "duration": "DAY",
            "price": "0",
            "squareoff": "0",
            "stoploss": "0",
            "quantity": str(quantity)
        }
        order_id = smart_api.placeOrder(params)
        logger.info(f"Order placed successfully. Order ID: {order_id}")
    except Exception as e:
        logger.exception(f"An error occurred while placing an order: {e}")


def main():
    """
    The main function of the trading bot.
    """
    logger.info("Starting Angel Broking trading bot...")

    smart_api = login(config.API_KEY, config.CLIENT_CODE, config.PASSWORD, config.TOTP)

    if smart_api:
        logger.info("Bot is running. Press Ctrl+C to stop.")
        try:
            while True:
                logger.info("Checking for trading signals...")
                df = get_historical_data(smart_api, config.SYMBOL, config.TIMEFRAME)

                if df is not None:
                    df = calculate_moving_averages(df)
                    signal = check_crossover(df)

                    if signal:
                        logger.info(f"Signal found: {signal}")
                        # place_order(smart_api, config.SYMBOL, signal)
                        logger.warning("Order placement is commented out for safety.")

                logger.info("Waiting for the next interval...")
                time.sleep(300)
        except KeyboardInterrupt:
            logger.info("Bot stopped by user.")

if __name__ == "__main__":
    main()
