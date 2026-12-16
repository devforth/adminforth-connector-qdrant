import { QdrantClient } from '@qdrant/js-client-rest';
import dayjs from 'dayjs';

import type {
	AdminForthConfig,
	AdminForthResource,
	AdminForthResourceColumn,
	IAdminForthAndOrFilter,
	IAdminForthDataSourceConnector,
	IAdminForthSort,
} from 'adminforth';
import {
	AdminForthDataTypes,
	AdminForthFilterOperators,
	checkIfFieldIsInsideResourceColumns,
	AdminForthSortDirections,
  AdminForthBaseConnector,
	walkFilter,
} from 'adminforth';

type QdrantPointId = string | number;
type QdrantPoint = {
	id?: QdrantPointId;
	payload?: Record<string, any> | null;
	vector?: unknown;
};

// an empty "should" matches every point in Qdrant
const MATCH_NOTHING = { has_id: [] };
const RANGE_TYPES = [AdminForthDataTypes.INTEGER, AdminForthDataTypes.FLOAT, AdminForthDataTypes.DECIMAL, AdminForthDataTypes.DATE, AdminForthDataTypes.DATETIME];
const UUID = /^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{32})$/i;

class QdrantConnector extends AdminForthBaseConnector implements IAdminForthDataSourceConnector {
	filterCapabilities = {
		contract: 1 as const,
		operators: [
			AdminForthFilterOperators.EQ, AdminForthFilterOperators.NE,
			AdminForthFilterOperators.GT, AdminForthFilterOperators.GTE,
			AdminForthFilterOperators.LT, AdminForthFilterOperators.LTE,
			AdminForthFilterOperators.IN, AdminForthFilterOperators.NIN,
			AdminForthFilterOperators.IS_EMPTY, AdminForthFilterOperators.IS_NOT_EMPTY,
		],
		arrayMembership: true,
		insecureRawNoSQL: true,
	};

	async setupClient(url: string): Promise<void> {
		const parsed = new URL(url);
    const apiKey = parsed.searchParams.get('apiKey');
		this.client = new QdrantClient({
			url: `http://${parsed.host}`,
      ...(apiKey ? { apiKey } : {}),
		});
	}

	private getCollectionName(resource: AdminForthResource): string {
		return resource.table;
	}

  // Qdrant point ids are unsigned integers or UUIDs, and has_id fails the whole request on anything else
	private normalizePointId(value: any): QdrantPointId | null {
		if (typeof value === 'number') {
			return Number.isSafeInteger(value) && value >= 0 ? value : null;
		}
		if (typeof value === 'string') {
			const trimmed = value.trim();
			if (/^\d+$/.test(trimmed) && Number.isSafeInteger(Number(trimmed))) {
				return Number(trimmed);
			}
			return UUID.test(trimmed) ? trimmed : null;
		}
		throw new Error(`Unsupported Qdrant point id type: ${typeof value}`);
	}

  // get all collections
	async getAllTables(): Promise<Array<string>> {
		const collections = await this.client.getCollections();
		return (collections.collections ?? []).map((collection: { name: string }) => collection.name);
	}

	async isDatabaseEmpty(): Promise<boolean> {
		const collections = await this.client.getCollections();
		return (collections.collections ?? []).length === 0;
	}

  // discover fields 
	async discoverFields(resource: AdminForthResource): Promise<{ [key: string]: AdminForthResourceColumn; }> {
			return resource.columns.filter((col) => !col.virtual).reduce((acc, col) => {
					if (!col.type) {
							throw new Error(`Type is not defined for column ${col.name} in resource ${resource.table}`);
					}
          //@ts-ignore
					acc[col.name] = {
							name: col.name,
							type: col.type,
							primaryKey: col.primaryKey,
							virtual: col.virtual,
							_underlineType: col._underlineType,
					};
					return acc;
			}, {});
	}

  // get field value
	getFieldValue(field: AdminForthResourceColumn, value: any) {
		if (value === undefined) {
			return null;
		}
		if (field.type === AdminForthDataTypes.DATETIME) {
			return value ? dayjs(value).toISOString() : null;
		}
		if (field.type === AdminForthDataTypes.DATE) {
			return value ? dayjs(value).format('YYYY-MM-DD') : null;
		}
		if (field.type === AdminForthDataTypes.BOOLEAN) {
			return value === null ? null : !!value;
		}
		return value;
	}

  //just passthrough
	setFieldValue(_field: AdminForthResourceColumn, value: any) {
		return value;
	}
  
  // detect column type for the discover fields
	private detectColumnType(value: any): AdminForthDataTypes {
		if (value === null || value === undefined) {
			return AdminForthDataTypes.STRING;
		}
		if (typeof value === 'boolean') {
			return AdminForthDataTypes.BOOLEAN;
		}
		if (typeof value === 'number') {
			return Number.isInteger(value) ? AdminForthDataTypes.INTEGER : AdminForthDataTypes.FLOAT;
		}
		if (typeof value === 'string') {
			if (dayjs(value).isValid() && value.includes('T')) {
				return AdminForthDataTypes.DATETIME;
			}
			return AdminForthDataTypes.STRING;
		}
		return AdminForthDataTypes.JSON;
	}

  // get field value from point based on field name
	private getPointFieldValue(point: QdrantPoint, fieldName: string): any {
		if (fieldName === 'id') {
			return point.id ?? null;
		}
		if (fieldName === 'payload') {
			return point.payload ?? null;
		}
		if (fieldName === 'vector') {
			return point.vector ?? null;
		}
		return point.payload?.[fieldName] ?? null;
	}

	// quoted so that '.' and '[]' are not a nested path; Qdrant can't escape '"' inside quotes
	private payloadKey(field: string): string {
		if (field === 'payload' || field === 'vector' || /["\\]/.test(field)) {
			throw new Error(`Qdrant connector can't filter or sort by '${field}'`);
		}
		return `"${field}"`;
	}

	private toQdrantFilter(filters: IAdminForthAndOrFilter, resource: AdminForthResource): any {
		const columnType = (field: string) => resource.dataSourceColumns.find((column) => column.name === field)?.type;
		const isRangeColumn = (field: string) => field !== 'id' && RANGE_TYPES.includes(columnType(field) as AdminForthDataTypes);
		// core gives DECIMAL values as strings
		const rangeValue = (field: string, value: any) => columnType(field) === AdminForthDataTypes.DECIMAL ? Number(value) : value;
		// is_empty also matches [], is_null does not match a missing key, and with a payload index is_null also matches ['a', null]
		const isNull = (field: string) => field === 'id' ? MATCH_NOTHING : {
			should: [
				{ must: [{ is_null: { key: this.payloadKey(field) } }, { is_empty: { key: this.payloadKey(field) } }] },
				{ must_not: [{ key: this.payloadKey(field), values_count: { gte: 0 } }] },
			],
		};
		const equals = (field: string, value: any) => {
			if (field === 'id') {
				const id = this.normalizePointId(value);
				return id === null ? MATCH_NOTHING : { has_id: [id] };
			}
			const key = this.payloadKey(field);
			// match.value takes only strings, integers and booleans, and range compares datetimes by value
			if (typeof value === 'number' || isRangeColumn(field)) {
				return { key, range: { gte: rangeValue(field, value), lte: rangeValue(field, value) } };
			}
			if (typeof value === 'string' || typeof value === 'boolean') {
				return { key, match: { value } };
			}
			throw new Error(`Qdrant connector can't compare '${field}' with a value of type ${typeof value}`);
		};
		const anyOf = (field: string, values: any[]) => [
			...values.filter((value) => value !== null).map((value) => equals(field, value)),
			...(values.includes(null) ? [isNull(field)] : []),
		];
		const unsupported = (what: string) => () => {
			throw new Error(`Qdrant connector does not support ${what} filters`);
		};

		return {
			must: [walkFilter<any>(filters, {
				and: (children) => ({ must: children }),
				or: (children) => children.length ? { should: children } : MATCH_NOTHING,
				compare: (field, operator, value) => {
					if (value === null) {
						return operator === AdminForthFilterOperators.EQ ? isNull(field)
							: operator === AdminForthFilterOperators.NE ? { must_not: [isNull(field)] }
							: MATCH_NOTHING;
					}
					if (operator === AdminForthFilterOperators.EQ) {
						return equals(field, value);
					}
					if (operator === AdminForthFilterOperators.NE) {
						return { must_not: [equals(field, value)] };
					}
					if (!isRangeColumn(field)) {
						throw new Error(`Qdrant connector can't compare '${field}' with ${operator}`);
					}
					return { key: this.payloadKey(field), range: { [operator]: rangeValue(field, value) } };
				},
				in: (field, values) => {
					const conditions = anyOf(field, values);
					return conditions.length ? { should: conditions } : MATCH_NOTHING;
				},
				nin: (field, values) => ({ must_not: anyOf(field, values) }),
				like: unsupported('like'),
				ilike: unsupported('ilike'),
				isEmpty: (field) => isNull(field),
				isNotEmpty: (field) => ({ must_not: [isNull(field)] }),
				fieldCompare: unsupported('rightField'),
				rawNoSql: (query) => query,
			})],
		};
	}

  // transform qdrant point to our record format  
	private mapPointToRecord(resource: AdminForthResource, point: QdrantPoint): Record<string, any> {
		const result: Record<string, any> = {};
		for (const column of resource.dataSourceColumns) {
			result[column.name] = this.getPointFieldValue(point, column.name);
		}
		return result;
	}

  // locally sort records
	private sortRecords(records: Record<string, any>[], sort: IAdminForthSort[]): Record<string, any>[] {
		if (!sort.length) {
			return records;
		}
		return [...records].sort((a, b) => {
			for (const sortItem of sort) {
				const left = a[sortItem.field];
				const right = b[sortItem.field];
				if (left === right) {
					continue;
				}
				if (left === null || left === undefined) {
					return sortItem.direction === AdminForthSortDirections.asc ? -1 : 1;
				}
				if (right === null || right === undefined) {
					return sortItem.direction === AdminForthSortDirections.asc ? 1 : -1;
				}
				if (left < right) {
					return sortItem.direction === AdminForthSortDirections.asc ? -1 : 1;
				}
				if (left > right) {
					return sortItem.direction === AdminForthSortDirections.asc ? 1 : -1;
				}
			}
			return 0;
		});
	}

  // check if we can sort in qdrant
	private canUseServerSideSort(resource: AdminForthResource, sort: IAdminForthSort[]): boolean {
		if (sort.length !== 1) {
			return false;
		}

		const fieldName = sort[0].field;
		if (['id', 'payload', 'vector'].includes(fieldName) || /["\\]/.test(fieldName)) {
			return false;
		}

		const column = resource.dataSourceColumns.find((item) => item.name === fieldName);
		if (!column) {
			return false;
		}

		return [
			AdminForthDataTypes.STRING,
			AdminForthDataTypes.INTEGER,
			AdminForthDataTypes.FLOAT,
			AdminForthDataTypes.BOOLEAN,
			AdminForthDataTypes.DATE,
			AdminForthDataTypes.DATETIME,
		].includes(column.type as AdminForthDataTypes);
	}

	private isBadRequestError(error: unknown): boolean {
		if (!(error instanceof Error)) {
			return false;
		}
		return /bad request/i.test(error.message);
	}

  // get scroll arguments for qdrant
	private getScrollArgs(resource: AdminForthResource, filters: IAdminForthAndOrFilter, limit: number) {
		return {
			limit,
			filter: this.toQdrantFilter(filters, resource),
			with_payload: true as const,
			with_vector: true as const,
		};
	}

  // scroll request to qdrant
	private async scrollPage(resource: AdminForthResource, filters: IAdminForthAndOrFilter, limit: number, sort: IAdminForthSort[]): Promise<{ response: any; usedServerSort: boolean; }> {
		const collectionName = this.getCollectionName(resource);
		const canUseServerSort = this.canUseServerSideSort(resource, sort);
		const baseArgs = this.getScrollArgs(resource, filters, limit);

		if (!canUseServerSort) {
			return {
				response: await this.client.scroll(collectionName, baseArgs),
				usedServerSort: false,
			};
		}

		try {
			return {
				response: await this.client.scroll(collectionName, {
					...baseArgs,
					order_by: {
						key: this.payloadKey(sort[0].field),
						direction: sort[0].direction === AdminForthSortDirections.asc ? 'asc' : 'desc',
					},
				}),
				usedServerSort: true,
			};
		} catch (error) {
			if (!this.isBadRequestError(error)) {
				throw error;
			}

			return {
				response: await this.client.scroll(collectionName, baseArgs),
				usedServerSort: false,
			};
		}
	}

	async getDataWithOriginalTypes({ resource, limit, offset, sort, filters }: {
		resource: AdminForthResource;
		limit: number;
		offset: number;
		sort: IAdminForthSort[];
		filters: IAdminForthAndOrFilter;
	}): Promise<any[]> {
		if (sort.some(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))) {
			throw new Error(`Invalid sort field: ${sort.find(s => !checkIfFieldIsInsideResourceColumns(s.field, resource))?.field}`);
		}

		const result = await this.scrollPage(resource, filters, Math.max(limit + offset, 1), sort);
		let records = ((result.response?.points ?? []) as QdrantPoint[]).map((point) => this.mapPointToRecord(resource, point));
		if (!result.usedServerSort) {
			records = this.sortRecords(records, sort);
		}

		return records.slice(offset, offset + limit);
	}

	async getCount({ resource, filters }: { resource: AdminForthResource; filters: IAdminForthAndOrFilter; }): Promise<number> {
		const filterValidation = this.validateAndNormalizeFilters(filters, resource);
		if (!filterValidation.ok) {
			throw new Error(filterValidation.error);
		}
		const result = await this.client.count(this.getCollectionName(resource), {
			filter: this.toQdrantFilter(filterValidation.normalizedFilters as IAdminForthAndOrFilter, resource),
			exact: true,
		});
		return result.count ?? 0;
	}

	async getMinMaxForColumnsWithOriginalTypes({ resource, columns }: { resource: AdminForthResource; columns: AdminForthResourceColumn[]; }): Promise<{ [key: string]: { min: any; max: any; }; }> {
		const response = await this.client.scroll(this.getCollectionName(resource), {
			limit: 10_000,
			with_payload: true,
			with_vector: true,
		});
		const records = ((response.points ?? []) as QdrantPoint[]).map((point) => this.mapPointToRecord(resource, point));
		const result: { [key: string]: { min: any; max: any; }; } = {};

		for (const column of columns) {
			const values = records.map((record) => record[column.name]).filter((value) => value !== null && value !== undefined);
			if (!values.length) {
				result[column.name] = { min: null, max: null };
				continue;
			}
			const sorted = [...values].sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
			result[column.name] = {
				min: sorted[0],
				max: sorted[sorted.length - 1],
			};
		}

		return result;
	}

	async createRecordOriginalValues(): Promise<string> {
		throw new Error('Qdrant connector is read-only for AdminForth operations');
	}

	async updateRecordOriginalValues(): Promise<void> {
		throw new Error('Qdrant connector is read-only for AdminForth operations');
	}

	async deleteRecord(): Promise<boolean> {
		throw new Error('Qdrant connector is read-only for AdminForth operations');
	}

	async deleteMany(): Promise<number> {
		throw new Error('Qdrant connector is read-only for AdminForth operations');
	}

	async close() {
		return;
	}
}

export default QdrantConnector;
