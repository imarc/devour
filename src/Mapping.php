<?php

namespace Devour;

/**
 *
 */
class Mapping
{
	/**
	 * 
	 */
	public const CONTEXT_ADJUNCT = 2;


	/**
	 * 
	 */
	public const CONTEXT_DEPENDENCY = 4;


	/**
	 * 
	 */
	protected $adjuncts = array();

	
	/**
	 *
	 */
	protected $dependencies = array();


	/**
	 *
	 */
	protected $destination = NULL;


	/**
	 * 
	 */
	protected $destinationOrderBys = array();


	/**
	 *
	 */
	protected $contextFields = array();


	/**
	 *
	 */
	protected $file = NULL;


	/**
	 *
	 */
	protected $fields = array();


	/**
	 *
	 */
	protected $filters = array();


	/**
	 *
	 */
	protected $generators = array();


	/**
	 *
	 */
	protected $immutable = FALSE;


	/**
	 *
	 */
	protected $joins = array();


	/**
	 *
	 */
	protected $key = NULL;


	/**
	 *
	 */
	protected $params = array();


	/**
	 *
	 */
	protected $persistent = FALSE;


	/**
	 *
	 */
	protected $source = NULL;


	/**
	 *
	 */
	protected $updateWheres = array();


	/**
	 *
	 */
	protected $wheres = array();


	/**
	 *
	 */
	public function __construct($source, $destination, $key)
	{
		$this->key         = $key;
		$this->source      = $source;
		$this->destination = $destination;

		settype($this->key, 'array');
	}


	/**
	 * 
	 */
	public function addAdjunct($adjunct, $keys)
	{
		$this->adjuncts[$adjunct] = $keys;

		return $this;
	}


	/**
	 *
	 */
	public function addDependency($dependency)
	{
		$this->dependencies[] = $dependency;

		return $this;
	}


	/**
	 *
	 */
	public function addContext($alias, $target)
	{
		$this->contextFields[$alias] = $target;

		return $this;
	}


	/**
	 * 
	 */
	public function addDestinationOrderBy($field, $direction) {
		$this->destinationOrderBys[$field] = $direction;
	}


	/**
	 *
	 */
	public function addField($alias, $target)
	{
		$this->fields[$alias] = $target;

		return $this;
	}


	/**
	 *
	 */
	public function addFilter($alias, $filter)
	{
		if (!isset($this->filters[$alias])) {
			$this->filters[$alias] = array();
		}

		$this->filters[$alias][] = $filter;

		return $this;
	}


	/**
	 *
	 */
	public function addJoin($alias, $target, $conditions)
	{
		if (!isset($this->joins[$target])) {
			$this->joins[$target] = array();
		}

		$this->joins[$target][$alias] = $conditions;

		return $this;
	}


	/**
	 *
	 */
	public function addParam($name, $value)
	{
		$this->params[$name] = $value;

		return $this;
	}


	/**
	 *
	 */
	public function addUpdateWhere($condition)
	{
		$this->updateWheres[] = $condition;

		return $this;
	}


	/**
	 *
	 */
	public function addWhere($condition)
	{
		$this->wheres[] = $condition;

		return $this;
	}


	/**
	 *
	 */
	public function canInsert()
	{
		return TRUE;
	}


	/**
	 *
	 */
	public function canUpdate()
	{
		return !$this->isImmutable();
	}


	/**
	 *
	 */
	public function canDelete()
	{
		return !$this->isImmutable() && !$this->isPersistent();
	}


	/**
	 *
	 */
	public function compose($string, ...$params)
	{
		$string = sprintf($string, ...$params);

		foreach ($this->params as $param => $value) {
			$string = preg_replace('#\{\{\s*' . $param . '\s*\}\}#', $value, $string);
		}

		return $string;
	}


	/**
	 * 
	 */
	public function composeSourceAdjunctKeyQuery(Mapping $adjunct, $ids)
	{
		$table = $adjunct->getDestination();
		$keys  = $this->adjuncts[$table];
		$terms = [];

		//
		// Placeholders rather than interpolated values.  Bind them with
		// composeSourceAdjunctKeyParams(), which derives its names from the same array offsets.
		//
		foreach (array_keys($ids) as $offset) {
			$terms[] = sprintf('RTRIM(LTRIM(%s)) = :adjunct_%s', $keys['source'], $offset);
		}

		$sql = $this->compose(
			'SELECT %s FROM %s WHERE %s AND (%s)',
			$adjunct->makeSourceKey(),
			$adjunct->makeSourceFrom(),
			$adjunct->makeSourceWheres(),
			join(' OR ', $terms)
		);

		return $sql;
	}


	/**
	 * Select an adjunct's destination rows for these parent records that the source no longer has.
	 *
	 * $keys are the adjunct keys the source still has for these parents.  Binds the same
	 * placeholders as composeSourceAdjunctKeyQuery(), via composeSourceAdjunctKeyParams().
	 *
	 * Only an adjunct whose key includes its parent column qualifies: such a row cannot move to
	 * another parent, so missing from this parent means removed.  A row keyed without its parent
	 * (a person under a firm) can move, and deleting it here would delete a record the source
	 * still has.  Returns NULL for those.
	 */
	public function composeDestinationAdjunctDeleteSelectQuery(Mapping $adjunct, $ids, array $keys): ?string
	{
		$table  = $adjunct->getDestination();
		$source = $this->adjuncts[$table]['source'] ?? NULL;
		$column = array_search($source, $adjunct->getFields(), TRUE);

		if ($column === FALSE || !in_array($column, $adjunct->getKey(), TRUE)) {
			return NULL;
		}

		$terms = [];

		foreach (array_keys($ids) as $offset) {
			$terms[] = sprintf('%s.%s = :adjunct_%s', $table, $column, $offset);
		}

		$sql    = 'SELECT %s.* FROM %s WHERE (%s)';
		$params = [$table, $table, join(' OR ', $terms)];

		if ($keys) {
			$sql     .= ' AND NOT %s';
			$params[] = $adjunct->makeDestinationInKeys($keys);
		}

		return $this->compose($sql, ...$params);
	}


	/**
	 * Values to bind into composeSourceAdjunctKeyQuery()'s placeholders.
	 *
	 * Offsets come from $ids as given.  unsynced() filters with array_filter(), which preserves
	 * keys, so the list handed here is not necessarily sequentially numbered.
	 */
	public function composeSourceAdjunctKeyParams($ids): array
	{
		$params = [];

		foreach ($ids as $offset => $id) {
			$params['adjunct_' . $offset] = $id[$this->key[0]];
		}

		return $params;
	}


	/**
	 * 
	 */
	public function composeSourceDependencyKeyQuery(Mapping $dependency, $ids)
	{
		$table = $dependency->getDestination();
		$key   = null;

		foreach ($this->dependencies as $dep) {
			if (is_array($dep) && $dep['table'] == $table) {
				$key = $dep;
				break;
			}
		}

		if (!$key) {
			return NULL;
		}

		$sql = $this->compose('SELECT %s FROM %s %s WHERE %s',
			$dependency->makeSourceKey(),
			$dependency->makeSourceFrom(),
			sprintf('INNER JOIN (%s) dep on %s = dep.%s',
				$this->composeSourceSelectQuery($ids),
				$key['source'],
				$key['key']
			),
			$dependency->makeSourceWheres()
		);

		return $sql;
	}


	/**
	 *
	 */
	public function composeDestinationExistingKeysQuery()
	{
		$sql = $this->compose(
			'SELECT %s FROM %s',
			$this->makeDestinationKey(),
			$this->getDestination()
		);

		return $sql;
	}


	/**
	 *
	 */
	public function composeSourceExistingKeysQuery()
	{
		$sql = $this->compose(
			'SELECT %s FROM %s WHERE %s',
			$this->makeSourceKey(),
			$this->makeSourceFrom(),
			$this->makeSourceWheres()
		);

		return $sql;
	}


	/**
	 * 
	 */
	public function composeSourceInsertSelectQuery()
	{
		$keys = [];
		foreach ($this->key as $key) {
			$keys[] = sprintf('devour_temp_%s.%s = %s.%s', $this->getDestination(), $key, $this->getDestination(), $key);
		}

		$join_keys = join(' AND ', $keys);

		$sql = $this->compose(
			'SELECT %s from devour_temp_%s LEFT OUTER JOIN %s ON (%s) WHERE %s.%s IS NULL',
			$this->makeTemporaryFields(),
			$this->getDestination(),
			$this->getDestination(),
			$join_keys,
			$this->getDestination(),
			$this->key[0]
		);

		return $sql;
	}

	/**
	 * 
	 */
	public function composeSourceDeleteSelectQuery($ids = array())
	{
		$keys = [];
		foreach ($this->getKey() as $key) {
			$keys[] = sprintf('devour_temp_%s.%s = %s.%s', $this->getDestination(), $key, $this->getDestination(), $key);
		}

		$join_keys = join(' AND ', $keys);

		$sql = 'SELECT %s.* from devour_temp_%s RIGHT OUTER JOIN %s ON (%s) WHERE devour_temp_%s.%s IS NULL';

		$params = [
			$this->getDestination(),
			$this->getDestination(),
			$this->getDestination(),
			$join_keys,
			$this->getDestination(),
			$this->key[0]
		];

		if (!empty($ids)) {
			if ($keys) {
				$sql .= ' AND %s';
				$params[] = $this->makeDestinationInKeys($ids);
			}
		}

		return $this->compose($sql, ...$params);
	}


	/**
	 * 
	 */
	public function composeSourceUpdateSelectQuery($force = FALSE, $limit = NULL, $offset = NULL)
	{
		$keys = [];
		foreach ($this->key as $key) {
			$keys[] = sprintf('devour_temp_%s.%s = %s.%s', $this->getDestination(), $key, $this->getDestination(), $key);
		}

		$join_keys = join(' AND ', $keys);

		if (count($this->destinationOrderBys)) {
			$chunk = ' ORDER BY ';
			$chunk .= join(', ', array_map(function ($field, $direction) {
				return sprintf('%s %s', $field, $direction);
			}, array_keys($this->destinationOrderBys), array_values($this->destinationOrderBys)));

			$chunk .= $limit  !== NULL ? sprintf(' LIMIT %d', $limit)   : '';
			$chunk .= $offset !== NULL ? sprintf(' OFFSET %d', $offset) : '';
		}
		
		$sql = $this->compose(
			'SELECT %s from devour_temp_%s inner JOIN %s ON (%s) WHERE %s.%s IS NOT NULL %s %s',
			$this->makeUpdateFields(),
			$this->getDestination(),
			$this->getDestination(),
			$join_keys,
			$this->getDestination(),
			$this->key[0],
			$force ? '' : ' AND devour_updated = TRUE',
			$chunk ?? ''
		);

		return $sql;
	}


	/**
	 * Select the mapped rows from the source, optionally limited to $keys.
	 *
	 * $temp adds the devour_updated flag the temporary table needs, computed from the update
	 * wheres.  It is off by default because this query is also embedded as a subquery to resolve
	 * dependency keys, where the flag is not wanted and {{ lastSynced }} may not be set yet.
	 */
	public function composeSourceSelectQuery($keys = NULL, $temp = FALSE)
	{
		$sql    = 'SELECT %s FROM %s WHERE %s';
		$params = [
			$this->makeSourceFields($temp),
			$this->makeSourceFrom(),
			$this->makeSourceWheres()
		];

		if ($keys) {
			$sql .= ' AND %s';
			$params[] = $this->makeSourceInKeys($keys);
		}

		$sql = $this->compose(
			$sql,
			...$params
		);

		return $sql;
	}


	/**
	 *
	 */
	public function composeSourceUpdatedKeysQuery(array $existing_keys)
	{
		$sql = $this->compose(
			'SELECT %s FROM %s WHERE (%s) AND %s',
			$this->makeSourceKey(),
			$this->makeSourceFrom(),
			$this->makeSourceUpdateWheres(),
			$this->makeSourceInKeys($existing_keys)
		);

		return $sql;
	}


	/**
	 * 
	 */
	public function composeKeys($ids)
	{
		return array_map(function($key) {
			$keys = [];
			foreach ($this->key as $id) {
				$keys[$id] = $key;
			}
			
			return $keys;
		}, $ids);
	}


	/**
	 * 
	 */
	public function getAdjuncts()
	{
		return $this->adjuncts;
	}


	/**
	 *
	 */
	public function getContextFields()
	{
		return $this->contextFields;
	}


	/**
	 *
	 */
	public function getDestination()
	{
		return $this->destination;
	}


	/**
	 *
	 */
	public function getFields()
	{
		return $this->fields;
	}


	/**
	 *
	 */
	public function getKey()
	{
		return $this->key;
	}


	/**
	 *
	 */
	public function getSource()
	{
		return $this->source;
	}


	/**
	 *
	 */
	public function getFilters($alias)
	{
		return array_merge(
			$this->filters['*'] ?? [],
			$this->filters[$alias] ?? []
		);
	}


	/**
	 *
	 */
	public function getGenerators()
	{
		return $this->generators;
	}


	/**
	 *
	 */
	public function getDependencies()
	{
		return $this->dependencies;
	}


	/**
	 * 
	 */
	public function isChunked()
	{
		return count($this->destinationOrderBys);
	}


	/**
	 *
	 */
	public function isImmutable()
	{
		return $this->immutable;
	}


	/**
	 *
	 */
	public function isPersistent()
	{
		return $this->persistent;
	}


	/**
	 *
	 */
	public function setGenerator($alias, $generator)
	{
		$this->generators[$alias] = $generator;

		return $this;
	}


	/**
	 *
	 */
	public function setImmutable($value)
	{
		$this->immutable = $value;
		return $this;
	}


	/**
	 *
	 */
	public function setFileConfig($type, array $config)
	{
		$this->file = [
			'type'   => $type,
			'config' => $config
		];

		return $this;
	}


	/**
	 *
	 */
	public function getFileConfig($type = NULL)
	{
		if (!$this->isFileSource()) {
			return NULL;
		}

		if ($type !== NULL && $this->file['type'] !== $type) {
			return NULL;
		}

		return $this->file['config'];
	}


	/**
	 *
	 */
	public function getFileType()
	{
		if (!$this->isFileSource()) {
			return NULL;
		}

		return $this->file['type'];
	}


	/**
	 *
	 */
	public function isFileSource($type = NULL)
	{
		if (!is_array($this->file) || empty($this->file['type'])) {
			return FALSE;
		}

		if ($type !== NULL && $this->file['type'] !== $type) {
			return FALSE;
		}

		return !empty($this->file['config']['path']);
	}


	/**
	 *
	 */
	public function setSource($source)
	{
		$this->source = $source;

		return $this;
	}


	/**
	 *
	 */
	public function setPersistent($value)
	{
		$this->persistent = $value;
		return $this;
	}


	/**
	 *
	 */
	protected function makeDestinationInKeys(array $keys)
	{
		return sprintf('(%s)', implode(' OR ', array_map(function($key) {
			$group = count($this->key) > 1 ? '(%s)' : '%s';

			return sprintf($group, implode(' AND ', array_map(function($field) use ($key) {
				if (is_string($key[$field])) {
					return sprintf("%s.%s = '%s'", $this->destination, $field, str_replace("'", "''", $key[$field]));
				} else {
					return sprintf("%s.%s = %s", $this->destination, $field, $key[$field]);
				}
			}, $this->key)));
		}, $keys)));
	}


	/**
	 *
	 */
	protected function makeDestinationKey()
	{
		return join(', ', $this->key);
	}


	/**
	 * 
	 */
	protected function makeDestinationOrderBys()
	{
		
	}


	/**
	 * 
	 */
	protected function makeTemporaryFields($contextual = TRUE)
	{
		$fields = $contextual ? array_merge($this->fields, $this->contextFields) : $this->fields;

		return join(', ', array_map(function($field) {
			return sprintf("devour_temp_%s.%s", $this->getDestination(), $field);
		}, array_keys($fields)));
	}


	/**
	 * 
	 */
	protected function makeUpdateFields()
	{
		$fields = array();

		foreach ($this->fields as $alias => $target) {
			$fields[] = sprintf('devour_temp_%s.%s as %s', $this->getDestination(), $alias, $alias);
		}

		foreach ($this->contextFields as $alias => $target) {
			$fields[] = sprintf('devour_temp_%s.%s as %s', $this->getDestination(), $alias, $alias);
		}

		return implode(', ', $fields);
	}


	/**
	 *
	 */
	protected function makeSourceFields($temp = FALSE)
	{
		$fields = array();

		foreach ($this->fields as $alias => $target) {
			$fields[] = sprintf('%s as %s', $target, $alias);
		}

		foreach ($this->contextFields as $alias => $target) {
			$fields[] = sprintf('%s as %s', $target, $alias);
		}

		if ($temp && count($this->updateWheres)) {
			$fields[] = sprintf('(CASE WHEN %s THEN 1 ELSE 0 END) as devour_updated', $this->makeSourceUpdateWheres());
		}

		return implode(', ', $fields);
	}


	/**
	 *
	 */
	protected function makeSourceFrom()
	{
		if (preg_match('/.+\s+.+/', $this->source)) {
			$source = [$this->source];
		} else {
			$source = [sprintf('%s %s', $this->source, $this->source)];
		}

		return implode(' LEFT JOIN ',  array_merge($source, $this->makeSourceJoins()));
	}


	/**
	 *
	 */
	protected function makeSourceInKeys(array $keys)
	{
		return sprintf('(%s)', implode(' OR ', array_map(function($key) {
			$group = count($this->key) > 1 ? '(%s)' : '%s';

			return sprintf($group, implode(' AND ', array_map(function($field) use ($key) {
				if (is_string($key[$field])) {
					return sprintf("RTRIM(LTRIM(%s)) = '%s'", $this->fields[$field], str_replace("'", "''", $key[$field]));
				} else {
					return sprintf("RTRIM(LTRIM(%s)) = %s", $this->fields[$field], $key[$field]);
				}
			}, $this->key)));
		}, $keys)));
	}


	/**
	 *
	 */
	protected function makeSourceJoins()
	{
		$joins = array();

		foreach ($this->joins as $target => $mapping) {
			foreach ($mapping as $alias => $conditions) {
				$joins[] = sprintf('%s %s ON %s', $target, $alias, implode(' AND ', $conditions));
			}
		}

		return $joins;
	}


	/**
	 *
	 */
	protected function makeSourceKey()
	{
		return join(', ', array_map(function($field) {
			return sprintf('%s as %s', $this->fields[$field], $field);
		}, $this->key));
	}


	/**
	 *
	 */
	protected function makeSourceUpdateWheres()
	{
		return implode(' OR ', $this->updateWheres) ?: 'NULL IS NULL';
	}


	/**
	 *
	 */
	protected function makeSourceWheres()
	{
		return implode(' AND ', $this->wheres) ?: 'NULL IS NULL';
	}
}
