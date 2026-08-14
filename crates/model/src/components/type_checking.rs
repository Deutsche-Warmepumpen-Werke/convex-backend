use std::collections::{
    BTreeMap,
    BTreeSet,
};

use async_recursion::async_recursion;
use common::{
    bootstrap_model::components::{
        definition::{
            ComponentExport,
            EnvVarValidator,
            HttpMountPath,
        },
        EnvBinding,
        ResolvedEnvBinding,
    },
    components::{
        CanonicalizedComponentFunctionPath,
        ComponentDefinitionPath,
        ComponentName,
        ComponentPath,
        Reference,
        Resource,
    },
    schemas::validator::Validator,
    types::HttpActionRoute,
};
use errors::ErrorMetadata;
use sync_types::{
    path::PathComponent,
    CanonicalizedUdfPath,
};
use value::identifier::Identifier;

use super::{
    file_based_routing::file_based_exports,
    types::EvaluatedComponentDefinition,
};
use crate::modules::HTTP_MODULE_PATH;

#[derive(Clone, Debug)]
pub struct CheckedComponent {
    pub definition_path: ComponentDefinitionPath,
    pub component_path: ComponentPath,

    /// The HTTP path prefix under which this component's HTTP routes are
    /// served. For the root component, this comes from `http_prefix` on
    /// its definition. For child components, this is the mount path declared
    /// in the parent's `http_mounts`. `None` if the component has no HTTP
    /// prefix.
    pub http_prefix: Option<String>,

    pub env: BTreeMap<Identifier, ResolvedEnvBinding>,
    pub child_components: BTreeMap<ComponentName, CheckedComponent>,
    pub http_routes: CheckedHttpRoutes,
    pub exports: BTreeMap<PathComponent, ResourceTree>,
}

#[derive(Clone, Debug)]
pub enum ResourceTree {
    Branch(BTreeMap<PathComponent, ResourceTree>),
    Leaf(Resource),
}

pub struct TypecheckContext<'a> {
    evaluated_definitions: &'a BTreeMap<ComponentDefinitionPath, EvaluatedComponentDefinition>,
    unbound_env_component_path: Option<ComponentPath>,
}

impl<'a> TypecheckContext<'a> {
    pub fn new(
        definitions: &'a BTreeMap<ComponentDefinitionPath, EvaluatedComponentDefinition>,
    ) -> Self {
        Self {
            evaluated_definitions: definitions,
            unbound_env_component_path: None,
        }
    }

    pub fn new_for_codegen(
        definitions: &'a BTreeMap<ComponentDefinitionPath, EvaluatedComponentDefinition>,
    ) -> anyhow::Result<Self> {
        let root = definitions
            .get(&ComponentDefinitionPath::root())
            .ok_or_else(|| {
                ErrorMetadata::bad_request("TypecheckError", "Root component definition not found")
            })?;
        let [target] = root.definition.child_components.as_slice() else {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                "Standalone component codegen requires a synthetic root with exactly one child \
                 component",
            ));
        };
        Ok(Self {
            evaluated_definitions: definitions,
            // Standalone component codegen mounts the target below a synthetic root
            // that cannot supply its environment bindings.
            unbound_env_component_path: Some(ComponentPath::root().push(target.name.clone())),
        })
    }

    #[fastrace::trace]
    pub async fn instantiate_root(&self) -> anyhow::Result<CheckedComponent> {
        let definition_path = ComponentDefinitionPath::root();
        let component_path = ComponentPath::root();
        let env = BTreeMap::new();
        let evaluated = self
            .evaluated_definitions
            .get(&definition_path)
            .ok_or_else(|| {
                ErrorMetadata::bad_request("TypecheckError", "Root component definition not found")
            })?;
        let http_prefix = evaluated
            .definition
            .http_prefix
            .as_ref()
            .map(|p| p.to_string());
        self.instantiate(definition_path, component_path, env, http_prefix)
            .await
    }

    #[async_recursion]
    pub async fn instantiate(
        &self,
        definition_path: ComponentDefinitionPath,
        component_path: ComponentPath,
        env: BTreeMap<Identifier, ResolvedEnvBinding>,
        http_prefix: Option<String>,
    ) -> anyhow::Result<CheckedComponent> {
        let evaluated = self
            .evaluated_definitions
            .get(&definition_path)
            .ok_or_else(|| {
                ErrorMetadata::bad_request(
                    "TypecheckError",
                    "Component definition not found: {definition_path:?}",
                )
            })?;

        // Only the component mounted directly under the synthetic root lacks
        // bindings. Components instantiated by that target must remain strict.
        let allow_unbound_env_vars =
            self.unbound_env_component_path.as_ref() == Some(&component_path);

        let mut builder = CheckedComponentBuilder::check_env(
            &definition_path,
            &component_path,
            evaluated,
            env,
            allow_unbound_env_vars,
        )?;

        // Pre-compute the HTTP mount path for each child component by name.
        // Child mount paths are absolute from the deployment root.
        let http_mount_by_child: BTreeMap<ComponentName, &HttpMountPath> = evaluated
            .definition
            .http_mounts
            .iter()
            .filter_map(|(mount_path, reference)| {
                if let Reference::ChildComponent {
                    component: name,
                    attributes,
                } = reference
                    && attributes.is_empty()
                {
                    Some((name.clone(), mount_path))
                } else {
                    None
                }
            })
            .collect();

        // Instantiate children in the order of the TS API's `.use()` calls.
        for instantiation in &evaluated.definition.child_components {
            let child_component_path = component_path.push(instantiation.name.clone());

            // Validate the child's env bindings against declarations.
            let child_evaluated = self
                .evaluated_definitions
                .get(&instantiation.path)
                .ok_or_else(|| {
                    ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!("Component definition not found: {:?}", instantiation.path),
                    )
                })?;
            validate_component_env(
                &child_component_path,
                &child_evaluated.definition.env_vars,
                &instantiation.env,
                Some(&evaluated.definition.env_vars),
            )?;
            if !instantiation.args.is_empty() && child_evaluated.definition.init.is_none() {
                anyhow::bail!(ErrorMetadata::bad_request(
                    "InvalidComponentArgs",
                    format!(
                        "Component '{child_component_path}' was passed arguments but doesn't \
                         declare an init in `defineComponent`."
                    ),
                ));
            }

            // Chain-resolve ParentEnvVar bindings through the component hierarchy.
            let mut resolved_env = BTreeMap::new();
            for (child_key, binding) in &instantiation.env {
                let resolved = match binding {
                    EnvBinding::Value(value) => ResolvedEnvBinding::Value(value.clone()),
                    EnvBinding::ParentEnvVar(name) if component_path.is_root() => {
                        ResolvedEnvBinding::DeploymentEnvVar(name.clone())
                    },
                    EnvBinding::ParentEnvVar(parent_name) => {
                        let parent_id: Identifier = parent_name
                            .as_ref()
                            .parse()
                            .expect("validate_component_env verified parseability");
                        match builder.env.get(&parent_id) {
                            Some(resolved) => resolved.clone(),
                            // Only the synthetic codegen root lacks the actual deployment binding.
                            None if allow_unbound_env_vars => {
                                ResolvedEnvBinding::DeploymentEnvVar(parent_name.clone())
                            },
                            None => continue,
                        }
                    },
                    // Resolve sibling function references from evaluated definitions.
                    EnvBinding::Reference(reference) => {
                        ResolvedEnvBinding::Function(self.resolve_env_function_reference(
                            &builder,
                            &child_component_path,
                            child_key,
                            reference,
                        )?)
                    },
                };
                resolved_env.insert(child_key.clone(), resolved);
            }

            // The child's http_prefix is its absolute mount path (if mounted via HTTP).
            let child_http_prefix =
                http_mount_by_child
                    .get(&instantiation.name)
                    .map(|mount_path| {
                        let mount_str: &str = mount_path;
                        // For non-root components, the http_prefix is the
                        // absolute URL path where the parent is mounted, so we
                        // compose it with the child's mount path. For the root,
                        // http_prefix is the app's httpPrefix (only affects the
                        // root's own routes), and mount paths are already
                        // absolute.
                        if !component_path.is_root()
                            && let Some(parent_prefix) = &http_prefix
                        {
                            return format!("{}{}", parent_prefix.trim_end_matches('/'), mount_str);
                        }
                        mount_str.to_string()
                    });
            let child_component = self
                .instantiate(
                    instantiation.path.clone(),
                    child_component_path,
                    resolved_env,
                    child_http_prefix,
                )
                .await?;
            builder.insert_child_component(instantiation.name.clone(), child_component)?;
        }

        // Check that our HTTP mounts are valid and nonoverlapping.
        for (mount_path, reference) in &evaluated.definition.http_mounts {
            builder.insert_http_mount(self.evaluated_definitions, mount_path, reference)?;
        }

        // Finally, resolve our exports and build the component.
        let component = builder.build_exports(http_prefix)?;

        Ok(component)
    }

    fn resolve_env_function_reference(
        &self,
        parent: &CheckedComponentBuilder<'_>,
        child_component_path: &ComponentPath,
        env_name: &Identifier,
        reference: &Reference,
    ) -> anyhow::Result<CanonicalizedComponentFunctionPath> {
        let invalid = |msg: String| {
            ErrorMetadata::bad_request(
                "TypecheckError",
                format!("Component {child_component_path} env var \"{env_name}\" {msg}"),
            )
        };
        let path = match reference {
            Reference::Function(udf_path) => parent
                .resolve_function(udf_path)
                .ok_or_else(|| invalid(format!("references {udf_path}, which doesn't exist")))?,
            Reference::ChildComponent {
                component,
                attributes,
            } => {
                let sibling_path = parent.component_path.push(component.clone());
                anyhow::ensure!(
                    &sibling_path != child_component_path,
                    invalid("references its own component".to_string())
                );
                let sibling_name = &**component;
                let sibling = parent
                    .evaluated
                    .definition
                    .child_components
                    .iter()
                    .find(|child| &child.name == component)
                    .ok_or_else(|| {
                        invalid(format!(
                            "references unknown sibling component {sibling_name}"
                        ))
                    })?;
                // Use the evaluated definition because it is available even if the sibling has
                // not been instantiated yet.
                let definition =
                    self.evaluated_definitions
                        .get(&sibling.path)
                        .ok_or_else(|| {
                            invalid(format!(
                                "references component {sibling_name}, whose definition is missing"
                            ))
                        })?;

                let not_exported = || {
                    invalid(format!(
                        "references a function that component {sibling_name} doesn't export"
                    ))
                };
                let exports = ComponentExport::Branch(file_based_exports(&definition.functions)?);
                let mut export = &exports;
                for attribute in attributes {
                    let ComponentExport::Branch(children) = export else {
                        return Err(not_exported().into());
                    };
                    export = children.get(attribute).ok_or_else(not_exported)?;
                }
                match export {
                    ComponentExport::Leaf(Reference::Function(udf_path)) => {
                        CanonicalizedComponentFunctionPath {
                            component: sibling_path,
                            udf_path: udf_path.clone(),
                        }
                    },
                    ComponentExport::Branch(_) => anyhow::bail!(invalid(
                        "must be bound to a single function, not a component or namespace"
                            .to_string()
                    )),
                    ComponentExport::Leaf(_) => return Err(not_exported().into()),
                }
            },
            Reference::CurrentSystemUdfInComponent { .. } => {
                anyhow::bail!(invalid(format!("has an invalid reference {reference:?}")))
            },
        };
        Ok(path)
    }
}

pub fn validate_component_env(
    component_path: &ComponentPath,
    env_validators: &BTreeMap<Identifier, EnvVarValidator>,
    env: &BTreeMap<Identifier, EnvBinding>,
    parent_env_validators: Option<&BTreeMap<Identifier, EnvVarValidator>>,
) -> anyhow::Result<()> {
    for (env_name, binding) in env {
        let child_validator = env_validators.get(env_name).ok_or_else(|| {
            ErrorMetadata::bad_request(
                "TypecheckError",
                format!("Component {component_path} has no env var named \"{env_name}\""),
            )
        })?;
        match binding {
            EnvBinding::Value(value) => {
                child_validator.check_provided_value(value).map_err(|_| {
                    ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} has an invalid value for env var \
                             \"{env_name}\": expected {}",
                            child_validator.validator
                        ),
                    )
                })?;
            },
            EnvBinding::Reference(_) => {
                if !matches!(child_validator.validator, Validator::Function(_)) {
                    anyhow::bail!(ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} env var \"{env_name}\" is declared as {}, \
                             so it can't be bound to a function reference",
                            child_validator.validator
                        ),
                    ));
                }
            },
            EnvBinding::ParentEnvVar(parent_name) => {
                let Some(parent_env_validators) = parent_env_validators else {
                    continue;
                };
                let parent_id: Identifier = parent_name.as_ref().parse().map_err(|e| {
                    ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} env var \"{env_name}\" references invalid \
                             parent env var name {parent_name}: {e}"
                        ),
                    )
                })?;
                let parent_validator = parent_env_validators.get(&parent_id).ok_or_else(|| {
                    ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} env var \"{env_name}\" references \
                             undeclared parent env var {parent_name}"
                        ),
                    )
                })?;
                if parent_validator.optional && !child_validator.optional {
                    anyhow::bail!(ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} env var \"{env_name}\" is required, but \
                             parent env var {parent_name} is optional"
                        ),
                    ));
                }
                if !parent_validator
                    .validator
                    .is_subset(&child_validator.validator)
                {
                    let msg = if matches!(child_validator.validator, Validator::Function(_)) {
                        format!(
                            "Component {component_path} env var \"{env_name}\" needs a function, \
                             but parent env var {parent_name} is declared as {}",
                            parent_validator.validator
                        )
                    } else {
                        format!(
                            "Component {component_path} env var \"{env_name}\" is declared as {}, \
                             which parent env var {parent_name}, declared as {}, doesn't satisfy",
                            child_validator.validator, parent_validator.validator
                        )
                    };
                    anyhow::bail!(ErrorMetadata::bad_request("TypecheckError", msg));
                }
            },
        }
    }
    Ok(())
}

struct CheckedComponentBuilder<'a> {
    definition_path: &'a ComponentDefinitionPath,
    component_path: &'a ComponentPath,
    evaluated: &'a EvaluatedComponentDefinition,

    // Phase 1: Env bindings are checked immediately at construction time.
    env: BTreeMap<Identifier, ResolvedEnvBinding>,

    // Phase 2: Add each child after checking its subtree.
    child_components: BTreeMap<ComponentName, CheckedComponent>,

    // Phase 3: The layer above mounts child component HTTP routes.
    http_routes: CheckedHttpRoutes,
    //
    // Phase 4: The layer above finalizes via `build`, passing in exports, which may depend on any
    // child component.
}

impl<'a> CheckedComponentBuilder<'a> {
    pub fn check_env(
        definition_path: &'a ComponentDefinitionPath,
        component_path: &'a ComponentPath,
        evaluated: &'a EvaluatedComponentDefinition,
        env: BTreeMap<Identifier, ResolvedEnvBinding>,
        allow_unbound_env_vars: bool,
    ) -> anyhow::Result<Self> {
        // Check env bindings against declared env vars.
        let env_validators = &evaluated.definition.env_vars;
        for env_name in env.keys() {
            if !env_validators.contains_key(env_name) {
                anyhow::bail!(ErrorMetadata::bad_request(
                    "TypecheckError",
                    format!("Component {component_path} has no env var named \"{env_name}\""),
                ));
            }
        }
        if !component_path.is_root() && !allow_unbound_env_vars {
            for (env_name, validator) in env_validators {
                if !validator.optional && !env.contains_key(env_name) {
                    anyhow::bail!(ErrorMetadata::bad_request(
                        "TypecheckError",
                        format!(
                            "Component {component_path} is missing required env var \"{env_name}\""
                        ),
                    ));
                }
            }
        }
        Ok(Self {
            definition_path,
            component_path,
            evaluated,

            env,
            child_components: BTreeMap::new(),
            http_routes: CheckedHttpRoutes::new(evaluated),
        })
    }

    fn insert_child_component(
        &mut self,
        name: ComponentName,
        component: CheckedComponent,
    ) -> anyhow::Result<()> {
        if self.child_components.contains_key(&name) {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "Component {} has multiple child components with the same name: {}",
                    self.definition_path, *name
                ),
            ));
        }
        self.child_components.insert(name, component);
        Ok(())
    }

    fn insert_http_mount(
        &mut self,
        evaluated_definitions: &BTreeMap<ComponentDefinitionPath, EvaluatedComponentDefinition>,
        mount_path: &HttpMountPath,
        reference: &Reference,
    ) -> anyhow::Result<()> {
        let Reference::ChildComponent {
            component,
            attributes,
        } = reference
        else {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                "Non-root child component references for HTTP mounts currently unsupported",
            ));
        };
        if !attributes.is_empty() {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                "Child component references with attributes currently unsupported",
            ));
        }

        let Some(child_component) = self.child_components.get(component) else {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "HTTP mount {mount_path:?} is invalid: Child component {} not found.",
                    **component
                ),
            ));
        };
        if !evaluated_definitions.contains_key(&child_component.definition_path) {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "Component definition not found: {:?}",
                    child_component.definition_path
                ),
            ));
        };
        if child_component.http_routes.is_empty() {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "HTTP mount {mount_path:?} is invalid: Child component {} doesn't have any \
                     HTTP routes.",
                    **component
                ),
            ));
        }
        self.http_routes.mount(mount_path.clone())?;
        Ok(())
    }

    fn build_exports(self, http_prefix: Option<String>) -> anyhow::Result<CheckedComponent> {
        let exports = file_based_exports(&self.evaluated.functions)?;
        let exports = self.resolve_exports(&exports)?;
        Ok(CheckedComponent {
            definition_path: self.definition_path.clone(),
            component_path: self.component_path.clone(),
            http_prefix,
            env: self.env,
            http_routes: self.http_routes,
            child_components: self.child_components,
            exports,
        })
    }

    fn resolve_exports(
        &self,
        exports: &BTreeMap<PathComponent, ComponentExport>,
    ) -> anyhow::Result<BTreeMap<PathComponent, ResourceTree>> {
        let mut result = BTreeMap::new();
        for (name, export) in exports {
            let node = match export {
                ComponentExport::Branch(exports) => {
                    ResourceTree::Branch(self.resolve_exports(exports)?)
                },
                ComponentExport::Leaf(reference) => self.resolve(reference)?,
            };
            result.insert(name.clone(), node);
        }
        Ok(result)
    }

    fn resolve_function(
        &self,
        udf_path: &CanonicalizedUdfPath,
    ) -> Option<CanonicalizedComponentFunctionPath> {
        let module = self.evaluated.functions.get(udf_path.module())?;
        module
            .functions
            .iter()
            .any(|f| &f.name == udf_path.function_name())
            .then(|| CanonicalizedComponentFunctionPath {
                component: self.component_path.clone(),
                udf_path: udf_path.clone(),
            })
    }

    fn resolve(&self, reference: &Reference) -> anyhow::Result<ResourceTree> {
        let unresolved_err = || {
            ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "Component {:?} has an unresolved export: {reference:?}",
                    self.definition_path
                ),
            )
        };
        let result = match reference {
            Reference::Function(path) => {
                let path = self.resolve_function(path).ok_or_else(unresolved_err)?;
                ResourceTree::Leaf(Resource::Function(path))
            },
            Reference::ChildComponent {
                component,
                attributes,
            } => {
                let child_component = self
                    .child_components
                    .get(component)
                    .ok_or_else(unresolved_err)?;
                child_component
                    .resolve_export(attributes)?
                    .ok_or_else(unresolved_err)?
            },
            Reference::CurrentSystemUdfInComponent { .. } => {
                anyhow::bail!(ErrorMetadata::bad_request(
                    "TypecheckError",
                    "CurrentSystemUdfInComponent reference currently unsupported",
                ));
            },
        };
        Ok(result)
    }
}

impl CheckedComponent {
    pub fn resolve_export(
        &self,
        attributes: &[PathComponent],
    ) -> anyhow::Result<Option<ResourceTree>> {
        let mut current = &self.exports;
        let mut attribute_iter = attributes.iter();
        while let Some(attribute) = attribute_iter.next() {
            let Some(export) = current.get(attribute) else {
                return Ok(None);
            };
            match export {
                ResourceTree::Branch(next) => {
                    current = next;
                    continue;
                },
                ResourceTree::Leaf(resource) => {
                    if !attribute_iter.as_slice().is_empty() {
                        anyhow::bail!("Unexpected component reference");
                    }
                    return Ok(Some(ResourceTree::Leaf(resource.clone())));
                },
            }
        }
        Ok(Some(ResourceTree::Branch(current.clone())))
    }
}

#[derive(Clone, Debug)]
pub struct CheckedHttpRoutes {
    http_module_routes: Option<Vec<HttpActionRoute>>,
    mounts: BTreeSet<HttpMountPath>,
}

impl CheckedHttpRoutes {
    pub fn new(evaluated: &EvaluatedComponentDefinition) -> Self {
        let http_module_routes = evaluated
            .functions
            .get(&HTTP_MODULE_PATH)
            .and_then(|module| module.http_routes.clone())
            .map(|routes| routes.into_iter().map(|r| r.route).collect());
        Self {
            http_module_routes,
            mounts: BTreeSet::new(),
        }
    }

    pub fn mount(&mut self, mount_path: HttpMountPath) -> anyhow::Result<()> {
        // Check that the mount path does not overlap with any prefix route from our
        // `http.js` or previously mounted route.
        if let Some(http_module_routes) = &self.http_module_routes
            && http_module_routes
                .iter()
                .any(|route| route.overlaps_with_mount(&mount_path))
        {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!("HTTP mount {mount_path:?} is invalid: Overlap with existing prefix route"),
            ));
        }
        if self.mounts.contains(&mount_path) {
            anyhow::bail!(ErrorMetadata::bad_request(
                "TypecheckError",
                format!(
                    "HTTP mount {mount_path:?} is invalid: Overlap with previously mounted route"
                ),
            ));
        }
        self.mounts.insert(mount_path);
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.http_module_routes
            .as_ref()
            .map(|r| r.is_empty())
            .unwrap_or(true)
            && self.mounts.is_empty()
    }
}

mod json {
    use std::collections::BTreeMap;

    use common::{
        bootstrap_model::components::SerializedResolvedEnvBinding,
        components::SerializedResource,
        types::SerializedHttpActionRoute,
    };
    use serde::{
        Deserialize,
        Serialize,
    };

    use super::{
        CheckedComponent,
        CheckedHttpRoutes,
        ResourceTree,
    };

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct SerializedCheckedComponent {
        definition_path: String,
        component_path: String,
        http_prefix: Option<String>,

        /// Always empty. CLIs that predate the removal of component arguments
        /// require it in the `start_push` response.
        #[serde(default)]
        args: BTreeMap<String, SerializedResource>,
        #[serde(default)]
        env: BTreeMap<String, SerializedResolvedEnvBinding>,
        child_components: BTreeMap<String, SerializedCheckedComponent>,
        http_routes: SerializedCheckedHttpRoutes,
        exports: BTreeMap<String, SerializedResourceTree>,
    }

    impl TryFrom<CheckedComponent> for SerializedCheckedComponent {
        type Error = anyhow::Error;

        fn try_from(value: CheckedComponent) -> Result<Self, Self::Error> {
            Ok(Self {
                definition_path: String::from(value.definition_path),
                component_path: String::from(value.component_path),
                http_prefix: value.http_prefix,
                args: BTreeMap::new(),
                env: value
                    .env
                    .into_iter()
                    .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
                child_components: value
                    .child_components
                    .into_iter()
                    .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
                http_routes: value.http_routes.try_into()?,
                exports: value
                    .exports
                    .into_iter()
                    .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
            })
        }
    }

    impl TryFrom<SerializedCheckedComponent> for CheckedComponent {
        type Error = anyhow::Error;

        fn try_from(value: SerializedCheckedComponent) -> Result<Self, Self::Error> {
            Ok(Self {
                definition_path: value.definition_path.parse()?,
                component_path: value.component_path.parse()?,
                http_prefix: value.http_prefix,
                env: value
                    .env
                    .into_iter()
                    .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
                child_components: value
                    .child_components
                    .into_iter()
                    .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
                http_routes: value.http_routes.try_into()?,
                exports: value
                    .exports
                    .into_iter()
                    .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                    .collect::<anyhow::Result<_>>()?,
            })
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    pub struct SerializedCheckedHttpRoutes {
        http_module_routes: Option<Vec<SerializedHttpActionRoute>>,
        mounts: Vec<String>,
    }

    impl TryFrom<CheckedHttpRoutes> for SerializedCheckedHttpRoutes {
        type Error = anyhow::Error;

        fn try_from(value: CheckedHttpRoutes) -> Result<Self, Self::Error> {
            let http_module_routes = value
                .http_module_routes
                .map(|routes| routes.into_iter().map(|s| s.try_into()).collect())
                .transpose()?;
            let mounts = value.mounts.into_iter().map(String::from).collect();
            Ok(Self {
                http_module_routes,
                mounts,
            })
        }
    }

    impl TryFrom<SerializedCheckedHttpRoutes> for CheckedHttpRoutes {
        type Error = anyhow::Error;

        fn try_from(value: SerializedCheckedHttpRoutes) -> Result<Self, Self::Error> {
            Ok(Self {
                http_module_routes: value
                    .http_module_routes
                    .map(|routes| {
                        routes
                            .into_iter()
                            .map(|s| s.try_into())
                            .collect::<anyhow::Result<_>>()
                    })
                    .transpose()?,
                mounts: value
                    .mounts
                    .into_iter()
                    .map(|s| s.parse())
                    .collect::<anyhow::Result<_>>()?,
            })
        }
    }

    #[derive(Debug, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase", tag = "type")]
    pub enum SerializedResourceTree {
        Branch {
            children: BTreeMap<String, SerializedResourceTree>,
        },
        Leaf {
            resource: SerializedResource,
        },
    }

    impl TryFrom<ResourceTree> for SerializedResourceTree {
        type Error = anyhow::Error;

        fn try_from(value: ResourceTree) -> Result<Self, Self::Error> {
            Ok(match value {
                ResourceTree::Branch(branch) => Self::Branch {
                    children: branch
                        .into_iter()
                        .map(|(k, v)| Ok((String::from(k), v.try_into()?)))
                        .collect::<anyhow::Result<_>>()?,
                },
                ResourceTree::Leaf(leaf) => Self::Leaf {
                    resource: leaf.try_into()?,
                },
            })
        }
    }

    impl TryFrom<SerializedResourceTree> for ResourceTree {
        type Error = anyhow::Error;

        fn try_from(value: SerializedResourceTree) -> Result<Self, Self::Error> {
            Ok(match value {
                SerializedResourceTree::Branch { children } => Self::Branch(
                    children
                        .into_iter()
                        .map(|(k, v)| Ok((k.parse()?, v.try_into()?)))
                        .collect::<anyhow::Result<_>>()?,
                ),
                SerializedResourceTree::Leaf { resource } => Self::Leaf(resource.try_into()?),
            })
        }
    }
}
pub use self::json::{
    SerializedCheckedComponent,
    SerializedResourceTree,
};

#[cfg(test)]
mod tests {
    use common::{
        bootstrap_model::components::definition::{
            ComponentDefinitionMetadata,
            ComponentDefinitionType,
            ComponentInstantiation,
            EnvVarValidator,
        },
        runtime::UnixTimestamp,
        schemas::validator::Validator,
    };
    use semver::Version;

    use super::*;
    use crate::udf_config::types::UdfConfig;

    fn instantiation(
        name: &str,
        path: &str,
        env: BTreeMap<Identifier, EnvBinding>,
    ) -> ComponentInstantiation {
        ComponentInstantiation {
            name: name.parse().unwrap(),
            path: path.parse().unwrap(),
            env,
            args: BTreeMap::new(),
        }
    }

    fn evaluated_component(
        path: ComponentDefinitionPath,
        definition_type: ComponentDefinitionType,
        child_components: Vec<ComponentInstantiation>,
        required_env_vars: &[&str],
    ) -> EvaluatedComponentDefinition {
        EvaluatedComponentDefinition {
            definition: ComponentDefinitionMetadata {
                path,
                definition_type,
                child_components,
                http_mounts: BTreeMap::new(),
                http_prefix: None,
                exports: BTreeMap::new(),
                init: None,
                env_vars: required_env_vars
                    .iter()
                    .map(|name| {
                        (
                            name.parse().unwrap(),
                            EnvVarValidator {
                                validator: Validator::String,
                                optional: false,
                            },
                        )
                    })
                    .collect(),
            },
            schema: None,
            functions: BTreeMap::new(),
            udf_config: UdfConfig {
                server_version: Version::new(1, 0, 0),
                import_phase_rng_seed: [0; 32],
                import_phase_unix_timestamp: UnixTimestamp::from_nanos(0),
            },
        }
    }

    fn codegen_definitions(
        nested_env: Option<BTreeMap<Identifier, EnvBinding>>,
    ) -> BTreeMap<ComponentDefinitionPath, EvaluatedComponentDefinition> {
        let root_path = ComponentDefinitionPath::root();
        let target_path: ComponentDefinitionPath = "target".parse().unwrap();
        let nested_path: ComponentDefinitionPath = "nested".parse().unwrap();

        let root = evaluated_component(
            root_path.clone(),
            ComponentDefinitionType::App,
            vec![instantiation("target", "target", BTreeMap::new())],
            &[],
        );
        let include_nested = nested_env.is_some();
        let target_children = nested_env
            .map(|env| vec![instantiation("nested", "nested", env)])
            .unwrap_or_default();
        let target = evaluated_component(
            target_path.clone(),
            ComponentDefinitionType::ChildComponent {
                name: "targetDefinition".parse().unwrap(),
            },
            target_children,
            &["TARGET_ENV"],
        );

        let mut definitions = BTreeMap::from([(root_path, root), (target_path, target)]);
        if include_nested {
            let nested = evaluated_component(
                nested_path.clone(),
                ComponentDefinitionType::ChildComponent {
                    name: "nestedDefinition".parse().unwrap(),
                },
                vec![],
                &["NESTED_ENV"],
            );
            definitions.insert(nested_path, nested);
        }
        definitions
    }

    #[tokio::test]
    async fn codegen_allows_unbound_env_on_synthetic_root_child() {
        let definitions = codegen_definitions(None);
        let context = TypecheckContext::new_for_codegen(&definitions).unwrap();

        context.instantiate_root().await.unwrap();
    }

    #[test]
    fn codegen_rejects_non_synthetic_root_shape() {
        let mut definitions = codegen_definitions(None);
        let root = definitions
            .get_mut(&ComponentDefinitionPath::root())
            .unwrap();
        root.definition.child_components.push(instantiation(
            "anotherTarget",
            "target",
            BTreeMap::new(),
        ));

        let error = TypecheckContext::new_for_codegen(&definitions)
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains("synthetic root with exactly one child"));
    }

    #[tokio::test]
    async fn ordinary_validation_rejects_unbound_env_on_root_child() {
        let definitions = codegen_definitions(None);
        let context = TypecheckContext::new(&definitions);

        let error = context.instantiate_root().await.unwrap_err().to_string();
        assert!(error.contains("missing required env var"));
        assert!(error.contains("TARGET_ENV"));
    }

    #[tokio::test]
    async fn codegen_rejects_unbound_required_env_on_nested_component() {
        let definitions = codegen_definitions(Some(BTreeMap::new()));
        let context = TypecheckContext::new_for_codegen(&definitions).unwrap();

        let error = context.instantiate_root().await.unwrap_err().to_string();
        assert!(error.contains("missing required env var"));
        assert!(error.contains("NESTED_ENV"));
    }

    #[tokio::test]
    async fn codegen_preserves_symbolic_env_binding_through_unbound_target() {
        let definitions = codegen_definitions(Some(BTreeMap::from([(
            "NESTED_ENV".parse().unwrap(),
            EnvBinding::ParentEnvVar("TARGET_ENV".parse().unwrap()),
        )])));
        let context = TypecheckContext::new_for_codegen(&definitions).unwrap();

        let root = context.instantiate_root().await.unwrap();
        let target = &root.child_components[&"target".parse::<ComponentName>().unwrap()];
        let nested = &target.child_components[&"nested".parse::<ComponentName>().unwrap()];
        assert_eq!(
            nested.env.get(&"NESTED_ENV".parse::<Identifier>().unwrap()),
            Some(&ResolvedEnvBinding::DeploymentEnvVar(
                "TARGET_ENV".parse().unwrap()
            ))
        );
    }
}
