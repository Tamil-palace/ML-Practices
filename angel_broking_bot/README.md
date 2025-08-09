# Angel Broking API Trading Bot

This is a simple trading bot that uses the Angel Broking (now Angel One) SmartAPI to perform automated trading based on a moving average crossover strategy.

## Installation

1.  **Clone the repository:**
    ```
    git clone <repository_url>
    ```

2.  **Install the dependencies:**
    ```
    pip install -r requirements.txt
    ```
    (Note: A `requirements.txt` file will be created in a later step.)

## Configuration

1.  **Open the `config.py` file:**
    This file contains the configuration for the bot, including your API credentials.

2.  **Fill in your credentials:**
    You need to replace the placeholder values with your actual Angel Broking credentials:
    -   `API_KEY`: Your SmartAPI key.
    -   `API_SECRET`: Your SmartAPI secret.
    -   `CLIENT_CODE`: Your Angel Broking client ID.
    -   `PASSWORD`: Your Angel Broking account password.
    -   `TOTP`: A valid Time-based One-Time Password from your authenticator app.

3.  **Configure the trading parameters:**
    You can also configure the trading parameters in `config.py`:
    -   `SYMBOL`: The stock symbol to trade (e.g., "SBIN-EQ").
    -   `TIMEFRAME`: The timeframe for the historical data (e.g., "5minute").

## Running the Bot

1.  **Navigate to the bot's directory:**
    ```
    cd angel_broking_bot
    ```

2.  **Run the bot:**
    ```
    python3 bot.py
    ```

The bot will start running and will log its actions to the `bot.log` file.

## Disclaimer

This trading bot is for educational purposes only. Use it at your own risk. The author is not responsible for any financial losses.
