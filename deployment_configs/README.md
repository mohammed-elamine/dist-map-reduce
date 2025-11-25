# Deployment Configuration (Deprecated)

**⚠️ Note:** This directory is deprecated. Deployment configuration has been moved to the project root.

## Current Location

The main deployment configuration is now located at:

```
../deployment_config.json
```

## Why the Change?

- **Simpler structure**: Single deployment config at project root
- **Easier to find**: No need to navigate into subdirectory
- **Consistent with job configs**: Job configs are in `configs/`, deployment config at root
- **Template available**: `deployment_config.template.json` for easy setup

## Migration

If you have custom deployment configs in this directory, move them to the project root:

```bash
# Example: Move your custom config
mv deployment_configs/my_config.json deployment_config.json
```

## See Also

- [../deployment_config.json](../deployment_config.json) - Active deployment configuration
- [../deployment_config.template.json](../deployment_config.template.json) - Template for creating new configs
- [../docs/REMOTE_DEPLOYMENT.md](../docs/REMOTE_DEPLOYMENT.md) - Deployment documentation
