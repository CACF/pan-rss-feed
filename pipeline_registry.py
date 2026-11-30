"""
Central Pipeline Registry

Register category pipelines here.
To test specific categories, comment out unused pipelines.
"""

from scrapers.business.pipeline import BusinessPipeline
from scrapers.sports.pipeline import SportsPipeline
from scrapers.fashion.pipeline import FashionPipeline
from scrapers.entertainment.pipeline import EntertainmentPipeline
from scrapers.wafaq.pipeline import WafaqPipeline
from scrapers.meramuree.pipeline import MeraMurreePipeline
from scrapers.houstonpulse.pipeline import HoustonPulsePipeline
from scrapers.merapeshawar.pipeline import MeraPeshawarPipeline
from scrapers.karachi.pipeline import KarachiPipeline
from scrapers.merakp.pipeline import MeraKpPipeline

PIPELINES = [
    BusinessPipeline,
    SportsPipeline,
    FashionPipeline,
    WafaqPipeline,
    MeraMurreePipeline,
    HoustonPulsePipeline,
    EntertainmentPipeline,
    MeraPeshawarPipeline,
    KarachiPipeline,
    MeraKpPipeline,
]
