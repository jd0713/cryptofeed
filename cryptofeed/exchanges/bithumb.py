'''
Copyright (C) 2017-2025 Bryant Moscon - bmoscon@gmail.com

Please see the LICENSE file for the terms and conditions
associated with this software.
'''
import logging
from decimal import Decimal
from typing import Tuple, Dict
from datetime import datetime as dt
from datetime import timedelta
import uuid

from yapic import json

from cryptofeed.symbols import Symbol, Symbols
from cryptofeed.connection import AsyncConnection, RestEndpoint, Routes, WebsocketEndpoint
from cryptofeed.defines import BUY, BITHUMB, SELL, TRADES, L2_BOOK
from cryptofeed.feed import Feed
from cryptofeed.types import Trade, OrderBook


LOG = logging.getLogger('feedhandler')


class Bithumb(Feed):
    '''
    Bithumb WebSocket API v1 implementation.
    
    Note: The new API uses KRW-BTC format for symbols (quote-base),
    different from the old API which used BTC_KRW format.
    '''
    id = BITHUMB
    websocket_endpoints = [WebsocketEndpoint('wss://ws-api.bithumb.com/websocket/v1')]
    rest_endpoints = [RestEndpoint('https://api.bithumb.com', routes=Routes(['/public/ticker/ALL_BTC', '/public/ticker/ALL_KRW']))]
    websocket_channels = {
        L2_BOOK: 'orderbook',
        TRADES: 'trade',
    }

    @classmethod
    def timestamp_normalize(cls, ts) -> float:
        if isinstance(ts, int):
            # New API sends timestamp in milliseconds
            return ts / 1000.0
        else:
            # Old API sends datetime
            return (ts - timedelta(hours=9)).timestamp()

    # Override symbol_mapping class method, because this bithumb is a very special case.
    # There is no actual page in the API for reference info.
    # Need to query the ticker endpoint by quote currency for that info
    # To qeury the ticker endpoint, you need to know which quote currency you want. So far, seems like the exhcnage
    # only offers KRW and BTC as quote currencies.
    @classmethod
    def symbol_mapping(cls, refresh=False) -> Dict:
        if Symbols.populated(cls.id) and not refresh:
            return Symbols.get(cls.id)[0]
        try:
            data = {}
            for ep in cls.rest_endpoints[0].route('instruments'):
                ret = cls.http_sync.read(ep, json=True, uuid=cls.id)
                if 'BTC' in ep:
                    data['BTC'] = ret
                else:
                    data['KRW'] = ret

            syms, info = cls._parse_symbol_data(data)
            Symbols.set(cls.id, syms, info)
            return syms
        except Exception as e:
            LOG.error("%s: Failed to parse symbol information: %s", cls.id, str(e), exc_info=True)
            raise

    @classmethod
    def _parse_symbol_data(cls, data: dict) -> Tuple[Dict, Dict]:
        ret = {}
        info = {'instrument_type': {}}

        for quote_curr, response in data.items():
            bases = response['data']
            for base_curr in bases.keys():
                if base_curr == 'date':
                    continue
                s = Symbol(base_curr, quote_curr)
                # New API uses KRW-BTC format (quote-base)
                ret[s.normalized] = f"{quote_curr}-{base_curr}"
                info['instrument_type'][s.normalized] = s.type

        return ret, info

    def __init__(self, max_depth=30, **kwargs):
        super().__init__(max_depth=max_depth, **kwargs)

    async def _trades(self, msg: dict, rtimestamp: float):
        '''
        New API format:
        {
            "type": "trade",
            "code": "KRW-BTC",
            "trade_price": 10579000,
            "trade_volume": 0.01,
            "ask_bid": "ASK",  // or "BID"
            "trade_date": "2020-01-29",
            "trade_time": "12:24:18",
            "trade_timestamp": 1580290658000,
            "sequential_id": 1580290658000000,
            "stream_type": "REALTIME"
        }
        
        Simple format uses abbreviated field names:
        ty, cd, tp, tv, ab, tms, sid, st
        '''
        # Handle both full and simple format
        code = msg.get('cd', msg.get('code'))
        price = msg.get('tp', msg.get('trade_price'))
        volume = msg.get('tv', msg.get('trade_volume'))
        ask_bid = msg.get('ab', msg.get('ask_bid'))
        timestamp = msg.get('tms', msg.get('trade_timestamp'))
        sequential_id = msg.get('sid', msg.get('sequential_id'))
        
        symbol = self.exchange_symbol_to_std_symbol(code)
        side = SELL if ask_bid == 'ASK' else BUY
        
        t = Trade(
            self.id, 
            symbol, 
            side, 
            Decimal(str(volume)), 
            Decimal(str(price)), 
            self.timestamp_normalize(timestamp),
            id=str(sequential_id),
            raw=msg
        )
        await self.callback(TRADES, t, rtimestamp)

    async def _orderbook(self, msg: dict, rtimestamp: float):
        '''
        {
            "type": "orderbook",
            "code": "KRW-BTC",
            "total_ask_size": 450.3526,
            "total_bid_size": 63.3006,
            "orderbook_units": [
                {
                    "ask_price": 478800,
                    "bid_price": 478300,
                    "ask_size": 4.3478,
                    "bid_size": 5.6370
                },
                ...
            ],
            "level": 1,
            "timestamp": 1725930007672,
            "stream_type": "REALTIME"
        }
        
        Note: When using format:SIMPLE, fields are abbreviated:
        ty, cd, tas, tbs, obu (with ap, bp, as, bs), tms, lv
        '''
        # Handle both full and simple format
        code = msg.get('cd', msg.get('code'))
        orderbook_units = msg.get('obu', msg.get('orderbook_units', []))
        timestamp = msg.get('tms', msg.get('timestamp'))
        
        symbol = self.exchange_symbol_to_std_symbol(code)
        
        if symbol not in self._l2_book:
            self._l2_book[symbol] = OrderBook(self.id, symbol, max_depth=self.max_depth)
        
        # Clear the book and rebuild from snapshot
        self._l2_book[symbol].book.bids = {}
        self._l2_book[symbol].book.asks = {}
        
        for unit in orderbook_units:
            # Handle both full and simple format
            bid_price = unit.get('bp', unit.get('bid_price', 0))
            bid_size = unit.get('bs', unit.get('bid_size', 0))
            ask_price = unit.get('ap', unit.get('ask_price', 0))
            ask_size = unit.get('as', unit.get('ask_size', 0))
            
            if bid_price > 0:
                self._l2_book[symbol].book.bids[Decimal(bid_price)] = Decimal(bid_size)
            if ask_price > 0:
                self._l2_book[symbol].book.asks[Decimal(ask_price)] = Decimal(ask_size)
        
        await self.book_callback(L2_BOOK, self._l2_book[symbol], rtimestamp, 
                                timestamp=self.timestamp_normalize(timestamp), 
                                raw=msg)

    async def message_handler(self, msg: str, conn, timestamp: float):
        msg = json.loads(msg, parse_float=Decimal)
        # Handle both full and simple format
        msg_type = msg.get('ty', msg.get('type'))

        if msg_type == 'trade':
            await self._trades(msg, timestamp)
        elif msg_type == 'orderbook':
            await self._orderbook(msg, timestamp)
        elif msg_type is None and msg.get('status', None) == '0000':
            return
        else:
            LOG.warning("%s: Unexpected message received: %s", self.id, msg)

    async def subscribe(self, conn: AsyncConnection):
        """
        Bithumb v1 WebSocket API subscription format:
        [
            {"ticket": "unique_ticket_id"},
            {"type": "orderbook", "codes": ["KRW-BTC"], "level": 1},
            {"type": "trade", "codes": ["KRW-BTC"]},
            {"format": "SIMPLE"}
        ]
        """
        if self.subscription:
            # Create ticket
            subscription_msg = [{"ticket": f"cryptofeed_{uuid.uuid4()}"}]
            
            # Add subscriptions for each channel
            for chan, symbols in self.subscription.items():
                if chan == 'orderbook':
                    # Convert symbols directly to exchange format
                    codes = []
                    for symbol in symbols:
                        # Symbol is already in exchange format from subscription
                        codes.append(symbol)
                    subscription_msg.append({
                        "type": "orderbook",
                        "codes": codes,
                        "isOnlySnapshot": False,
                        "isOnlyRealtime": False
                    })
                elif chan == 'trade':
                    codes = []
                    for symbol in symbols:
                        # Symbol is already in exchange format from subscription
                        codes.append(symbol)
                    subscription_msg.append({
                        "type": "trade", 
                        "codes": codes
                    })
            
            # Use SIMPLE format for compact messages
            subscription_msg.append({"format": "SIMPLE"})
            
            await conn.write(json.dumps(subscription_msg))
