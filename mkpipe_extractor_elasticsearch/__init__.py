from typing import Optional

from mkpipe.spark.base import BaseExtractor
from mkpipe.models import ConnectionConfig, ExtractResult, TableConfig
from mkpipe.utils import get_logger

logger = get_logger(__name__)


class ElasticsearchExtractor(BaseExtractor, variant='elasticsearch'):
    def __init__(self, connection: ConnectionConfig):
        self.connection = connection
        self.host = connection.host or 'localhost'
        self.port = connection.port or 9200
        self.username = connection.user
        self.password = connection.password
        self.scheme = connection.extra.get('scheme', 'http')
        self.api_key = connection.api_key

    def detect_tz_aware(self, table, spark):
        """Elasticsearch date fields are instants."""
        return table.iterate_column_type == 'datetime'

    def extract(self, table: TableConfig, spark, last_point: Optional[str] = None) -> ExtractResult:
        logger.info({
            'table': table.target_name,
            'status': 'extracting',
            'replication_method': table.replication_method.value,
        })

        from elasticsearch import Elasticsearch
        import pandas as pd

        es_kwargs = {
            'hosts': [f'{self.scheme}://{self.host}:{self.port}'],
            'verify_certs': self.connection.extra.get('verify_certs', False),
        }
        if self.api_key:
            es_kwargs['api_key'] = self.api_key
        elif self.username and self.password:
            es_kwargs['basic_auth'] = (self.username, self.password)

        es = Elasticsearch(**es_kwargs)

        index = table.name
        query = {'match_all': {}}
        has_static_bounds = table.filter_lower_bound is not None or table.filter_upper_bound is not None
        columns = table.iterate_columns
        is_multi = table.is_multi_iterate_column

        if table.replication_method.value == 'incremental' and table.iterate_column and has_static_bounds:
            range_cond = {}
            if table.filter_lower_bound is not None:
                range_cond['gte'] = table.filter_lower_bound
            if table.filter_upper_bound is not None:
                range_cond['lt'] = table.filter_upper_bound
            if is_multi:
                query = {'bool': {'should': [{'range': {col: range_cond}} for col in columns], 'minimum_should_match': 1}}
            else:
                query = {'range': {columns[0]: range_cond}}
            write_mode = 'append'
        elif table.replication_method.value == 'incremental' and last_point and table.iterate_column:
            last_point = self.normalize_watermark(last_point, table, spark)
            if is_multi:
                query = {'bool': {'should': [{'range': {col: {'gte': last_point}}} for col in columns], 'minimum_should_match': 1}}
            else:
                query = {'range': {columns[0]: {'gte': last_point}}}
            write_mode = 'append'
        else:
            write_mode = 'overwrite'

        scroll_size = table.fetchsize or 10000
        total_slices = table.partitions_count if table.partitions_count > 1 else 1
        results = []

        def scroll_slice(slice_id: int, total: int) -> list:
            slice_results = []
            search_kwargs = {'index': index, 'query': query, 'scroll': '5m', 'size': scroll_size}
            if total > 1:
                search_kwargs['slice'] = {'id': slice_id, 'max': total}
            r = es.search(**search_kwargs)
            sid = r['_scroll_id']
            h = r['hits']['hits']
            while h:
                for hit in h:
                    doc = hit['_source']
                    doc['_id'] = hit['_id']
                    slice_results.append(doc)
                r = es.scroll(scroll_id=sid, scroll='5m')
                sid = r['_scroll_id']
                h = r['hits']['hits']
            es.clear_scroll(scroll_id=sid)
            return slice_results

        if total_slices > 1:
            from concurrent.futures import ThreadPoolExecutor, as_completed
            with ThreadPoolExecutor(max_workers=total_slices) as executor:
                futures = [executor.submit(scroll_slice, s, total_slices) for s in range(total_slices)]
                for future in as_completed(futures):
                    results.extend(future.result())
        else:
            results = scroll_slice(0, 1)

        if not results:
            logger.info({'table': table.target_name, 'status': 'extracted', 'rows': 0})
            return ExtractResult(df=None, write_mode=write_mode)

        pdf = pd.DataFrame(results)
        df = spark.createDataFrame(pdf)

        last_point_value = None
        if table.replication_method.value == 'incremental' and table.iterate_column:
            values = [pdf[c].max() for c in columns]
            values = [v for v in values if v is not None and not pd.isna(v)]
            if values:
                last_point_value = self.format_watermark(max(values), table, spark)

        logger.info({
            'table': table.target_name,
            'status': 'extracted',
            'write_mode': write_mode,
            'rows': len(results),
        })

        return ExtractResult(df=df, write_mode=write_mode, last_point_value=last_point_value)
